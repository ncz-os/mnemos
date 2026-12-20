"""Oracle model-registry repository: SQL shape and bind-name consistency.

No live Oracle runs in CI. A scripted cursor records every statement and, more
importantly, checks that the named binds in the SQL are exactly the binds
supplied: Oracle rejects both a missing bind and an unused one, and a recording
stub that ignored the mismatch would let either through.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import ModelRecord, PriceBand, SyncLogEntry
from mnemos.persistence.oracle_model_registry import (
    OracleModelRegistryRepository,
    OracleRegistryWritePath,
)

_BIND = re.compile(r"(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)")
_LITERAL = re.compile(r"'(?:[^']|'')*'")
_MIGRATION = (
    Path(__file__).resolve().parents[2]
    / "mnemos"
    / "db_migrations"
    / "migrations_oracle"
    / "0078_model_registry_oracle_phase2.sql"
)


def _sql_binds(sql: str) -> set[str]:
    return set(_BIND.findall(_LITERAL.sub("''", sql)))


class ScriptedCursor:
    """Records statements, enforces bind-name agreement, replays queued rows."""

    description = (("C",),)

    def __init__(self, rows: list[Any] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows = list(rows or [])

    async def execute(self, sql: str, params: Any = None) -> None:
        wanted = _sql_binds(sql)
        supplied = set(params) if isinstance(params, dict) else set()
        assert wanted == supplied, f"bind mismatch: sql wants {sorted(wanted)}, supplied {sorted(supplied)}: {sql}"
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))

    async def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


def _tx(cursor: ScriptedCursor) -> Any:
    class Conn:
        def cursor(self) -> ScriptedCursor:
            return cursor

    return SimpleNamespace(conn=Conn())


def _model() -> ModelRecord:
    return ModelRecord(provider="openai", model_id="gpt-x", display_name="GPT X", family="gpt")


def _sqls(cursor: ScriptedCursor) -> list[str]:
    return [sql for sql, _ in cursor.executed]


@pytest.mark.asyncio
async def test_upsert_model_insert_binds_match_the_statement() -> None:
    cursor = ScriptedCursor()
    assert await OracleModelRegistryRepository().upsert_model(_tx(cursor), _model()) is True
    assert any(sql.startswith("INSERT INTO model_registry") for sql in _sqls(cursor))


@pytest.mark.asyncio
async def test_upsert_model_update_passes_only_the_binds_the_update_uses() -> None:
    cursor = ScriptedCursor(rows=[("openai",)])
    assert await OracleModelRegistryRepository().upsert_model(_tx(cursor), _model()) is False
    update = next(sql for sql in _sqls(cursor) if sql.startswith("UPDATE model_registry"))
    assert ":id" not in update and ":pm" not in update and ":bd" not in update


@pytest.mark.asyncio
async def test_curated_routing_replace_binds_the_lock_and_locks_a_sentinel_row() -> None:
    cursor = ScriptedCursor(rows=[(OracleModelRegistryRepository._CURATED_VERSION_LOCK,), (4,), ("v",)])
    with pytest.raises(Exception):  # the final re-read has no scripted row; only the SQL order matters here
        await OracleModelRegistryRepository().curated_routing_replace(_tx(cursor), rules=[], note="n")
    sqls = _sqls(cursor)
    assert "FOR UPDATE" in sqls[0] and "version = :v" in sqls[0]
    assert "MAX(version)" in sqls[1] and ":version_lock" in sqls[1]
    assert sqls[2].startswith("INSERT INTO curated_routing (version, rules, note")


@pytest.mark.asyncio
async def test_curated_routing_replace_provisions_the_sentinel_once_on_an_empty_table() -> None:
    cursor = ScriptedCursor(rows=[None, (OracleModelRegistryRepository._CURATED_VERSION_LOCK,), (None,)])
    with pytest.raises(Exception):
        await OracleModelRegistryRepository().curated_routing_replace(_tx(cursor), rules=[], note="n")
    sqls = _sqls(cursor)
    assert "FOR UPDATE" in sqls[0]
    assert sqls[1].startswith("INSERT INTO curated_routing (version, rules) VALUES")
    assert "FOR UPDATE" in sqls[2]


@pytest.mark.asyncio
async def test_a_lost_sentinel_insert_race_is_not_an_error() -> None:
    class RacingCursor(ScriptedCursor):
        async def execute(self, sql: str, params: Any = None) -> None:
            await super().execute(sql, params)
            if sql.startswith("INSERT INTO curated_routing (version, rules) VALUES"):
                raise RuntimeError("ORA-00001: unique constraint violated")

    cursor = RacingCursor(rows=[None, (OracleModelRegistryRepository._CURATED_VERSION_LOCK,)])
    await OracleModelRegistryRepository()._lock_curated_routing(cursor)
    assert sum("FOR UPDATE" in sql for sql in _sqls(cursor)) == 2


@pytest.mark.asyncio
async def test_curated_routing_get_and_health_read_bind_the_lock() -> None:
    cursor = ScriptedCursor()
    assert await OracleModelRegistryRepository().curated_routing_get(_tx(cursor)) is None
    assert ":version_lock" in _sqls(cursor)[0]


@pytest.mark.asyncio
async def test_sync_log_append_and_price_writes_bind_cleanly() -> None:
    repo = OracleModelRegistryRepository()
    cursor = ScriptedCursor(rows=[("openai",)])
    await repo.sync_log_append(
        _tx(cursor),
        SyncLogEntry(
            provider="openai",
            models_found=1,
            models_added=1,
            models_updated=0,
            models_deprecated=0,
            error=None,
            duration_ms=5,
            synced_at="2026-12-03T00:00:00+00:00",
        ),
    )
    cursor = ScriptedCursor(rows=[(1,)])
    await repo.upsert_price(
        _tx(cursor),
        PriceBand(provider="openai", model_id="gpt-x", pricing_model="payg", band="peak", price_in=2.0),
    )


def test_update_path_keeps_the_write_path_class_importable() -> None:
    assert OracleRegistryWritePath.update_model_row


def test_migration_concatenates_every_dynamic_sql_pair_and_never_modifies_a_lob() -> None:
    sql = _MIGRATION.read_text(encoding="utf-8")
    flat = " ".join(sql.split())
    for name in ("price_in", "price_out", "price_cached"):
        assert f"ck_model_prices_{name}_nonneg ' || 'CHECK" in flat
    assert "MODIFY (value VARCHAR2" not in flat
    assert "DBMS_LOB.SUBSTR" in flat and "RENAME COLUMN value_v TO value" in flat
    # no silent truncation: oversized values stop the migration, and each stage
    # checks the schema state it finds so an interrupted run can be repeated
    assert "RAISE_APPLICATION_ERROR" in flat and "GETLENGTH(value) > 1000" in flat
    assert "IF v_new = 0 THEN" in flat and "IF v_old = 0 AND v_new > 0 THEN" in flat
    assert flat.index("DEFAULT 0 NOT NULL") > 0
