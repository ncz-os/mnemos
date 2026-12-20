"""Fake-backed MySQL-family checks for source-intake write semantics."""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

import pytest

from mnemos.persistence.base import SourceIntakeDuplicate
from mnemos.persistence.mysql import MysqlSourceIntakeRepository


class _DuplicateKey(Exception):
    def __init__(self) -> None:
        super().__init__(1062, "duplicate key")


class _FakeOps:
    def __init__(self, *, duplicate_on: str | None = None) -> None:
        self.duplicate_on = duplicate_on
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> int:
        placeholders = sql.count("?")
        assert placeholders == len(args), (sql, args)
        self.calls.append((sql, args))
        if self.duplicate_on and sql.startswith(f"INSERT INTO {self.duplicate_on}"):
            raise _DuplicateKey()
        return 1

    async def scalar(self, sql: str, *args: Any) -> int:
        assert sql == "SELECT COUNT(*) FROM intake_sources"
        assert not args
        return 0


class _DuplicateRepo(MysqlSourceIntakeRepository):
    def __init__(self, ops: _FakeOps) -> None:
        super().__init__(None)
        self.ops = ops

    @asynccontextmanager
    async def _call(self, tx: Any):
        yield self.ops

    async def _write_fence(self, ops: Any, key: str) -> None:
        return None


@pytest.mark.asyncio
async def test_mysql_source_insert_binds_every_column_and_duplicate_is_typed() -> None:
    repo = MysqlSourceIntakeRepository(None)
    values = {
        column: f"v_{column}"
        for column in (
            "source_id",
            "connector",
            "config",
            "namespace",
            "owner_id",
            "created_at",
            "enabled",
            "schedule_minutes",
            "last_pull_at",
            "last_content_hash",
            "last_status",
            "failure_count",
            "last_error",
        )
    }
    ops = _FakeOps()
    assert await repo._insert_first(ops, values)
    sql, args = ops.calls[0]
    assert sql.startswith("INSERT INTO intake_sources (")
    assert len(re.findall(r"\?", sql)) == len(args) == len(values)
    assert args == tuple(values.values())

    duplicate_ops = _FakeOps(duplicate_on="intake_sources")
    with pytest.raises(SourceIntakeDuplicate):
        await _DuplicateRepo(duplicate_ops).register_source(
            None,
            source_id="s",
            connector="c",
            config={},
            namespace="n",
            owner_id="o",
            created_at="2026-01-01T00:00:00.000000Z",
            enabled=True,
            schedule_minutes=None,
        )


@pytest.mark.asyncio
async def test_mysql_duplicate_hash_updates_only_newer_last_seen_and_reports_hit() -> None:
    repo = MysqlSourceIntakeRepository(None)
    ops = _FakeOps(duplicate_on="intake_hashes")
    params = {
        "content_hash": "a" * 64,
        "memory_id": b"memory-id",
        "source_id": "first-source",
        "recorded_at": "2026-01-01T00:00:00.000000Z",
        "last_seen_at": "2026-01-02T00:00:00.000000Z",
    }
    assert not await repo._claim_hash(ops, params)
    assert len(ops.calls) == 2
    insert_sql, insert_args = ops.calls[0]
    update_sql, update_args = ops.calls[1]
    assert insert_sql.count("?") == len(insert_args) == 5
    assert "UPDATE intake_hashes SET last_seen_at = ?" in update_sql
    assert "WHERE content_hash = ? AND last_seen_at < ?" in update_sql
    assert update_sql.count("?") == len(update_args) == 3
    assert update_args == (params["last_seen_at"], params["content_hash"], params["last_seen_at"])
    assert "source_id =" not in update_sql and "recorded_at =" not in update_sql
