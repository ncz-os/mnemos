"""V8-R06 low-severity follow-ups: exact embedding-dim parsing, scoped test
purge helpers and case-sensitive slug collation on MySQL/MariaDB/Db2."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from mnemos.persistence.schema import (
    _column_embed_dim,
    read_sqlite_embedding_column_dim,
)


class _FakeCursor:
    def __init__(self, row: Any):
        self._row = row

    async def fetchone(self) -> Any:
        return self._row

    async def close(self) -> None:
        return None


class _FakeConn:
    def __init__(self, ddl: str):
        self._ddl = ddl

    async def execute(self, sql: str, params: Any = None) -> _FakeCursor:
        return _FakeCursor({"sql": self._ddl})


def _sqlite_width(ddl: str) -> int | None:
    return asyncio.run(read_sqlite_embedding_column_dim(_FakeConn(ddl)))


def test_vec0_parse_reads_the_declared_embedding_column_only() -> None:
    """A decoy float[] elsewhere in the vec0 DDL is not read as the width."""
    ddl = (
        "CREATE VIRTUAL TABLE memory_embedding_vec USING vec0("
        "memory_id TEXT PRIMARY KEY, "
        "distance_metric float[512], "
        "embedding float[1024] distance_metric=cosine)"
    )
    assert _sqlite_width(ddl) == 1024


def test_vec0_parse_ignores_float_width_in_comment() -> None:
    """A float[N] inside a comment is not the declared column."""
    ddl = (
        "CREATE VIRTUAL TABLE memory_embedding_vec USING vec0("
        "memory_id TEXT PRIMARY KEY, "
        "-- float[512] decoy\n"
        "embedding float[1024])"
    )
    assert _sqlite_width(ddl) == 1024


def test_vec0_parse_returns_none_when_no_declared_embedding_column() -> None:
    ddl = "CREATE VIRTUAL TABLE memory_embedding_vec USING vec0(memory_id TEXT PRIMARY KEY)"
    assert _sqlite_width(ddl) is None


def test_column_embed_dim_parses_only_a_vector_declaration() -> None:
    """The first-integer-in-the-type scan is gone: non-vector types give None."""
    assert _column_embed_dim("vector(1024)") == 1024
    assert _column_embed_dim("VECTOR(1024, FLOAT32)") == 1024
    assert _column_embed_dim("float[768]") == 768
    assert _column_embed_dim("varchar(255)") is None
    assert _column_embed_dim("decimal(10,2)") is None
    assert _column_embed_dim("tinyint(1)") is None
    assert _column_embed_dim("bit(8)") is None
    assert _column_embed_dim("text") is None
    assert _column_embed_dim("something 42 weird") is None


@pytest.mark.asyncio
async def test_sqlite_live_vec0_dimension_exact(tmp_path: Any) -> None:
    """Live SQLite vec0 table: the declared embedding width is reported."""
    import sqlite3

    from mnemos.persistence.schema import read_sqlite_embedding_column_dim

    path = tmp_path / "vec0.db"
    conn = sqlite3.connect(path)
    try:
        try:
            conn.execute(
                "CREATE VIRTUAL TABLE memory_embedding_vec USING vec0("
                "memory_id TEXT PRIMARY KEY, embedding float[16] distance_metric=cosine)"
            )
        except sqlite3.OperationalError:
            pytest.skip("sqlite-vec extension unavailable in this sqlite3 build")
        conn.commit()
        width = await read_sqlite_embedding_column_dim(conn)
        assert width == 16
    finally:
        conn.close()


# ── (c) slug collation: binary, case-sensitive on MySQL/MariaDB/Db2 ─────────


def test_mysql_and_mariadb_slug_columns_declare_utf8mb4_bin() -> None:
    """Fresh-install DDL pins slug/namespace to the binary collation."""
    from pathlib import Path

    import mnemos.persistence.mysql as mysql_mod

    text = Path(mysql_mod.__file__).read_text()
    slug_lines = [line for line in text.splitlines() if "slug" in line and "VARCHAR(255)" in line]
    assert slug_lines
    for line in slug_lines:
        assert "COLLATE utf8mb4_bin" in line, line
        assert "CHARACTER SET utf8mb4" in line, line


def test_db2_slug_columns_inherit_identity_collation() -> None:
    """Db2 has no per-column COLLATE: identity collation is byte-order."""
    from pathlib import Path

    migrations = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_db2"
    assert (migrations / "0090_agent_identity_agent_id_collation.sql").read_text().find("IDENTITY") != -1
    for name in ("0075_pinakes_review_lifecycle.sql", "0086_pinakes_compiled_records.sql"):
        body = (migrations / name).read_text()
        assert "slug           VARCHAR(255)" in body or "slug             VARCHAR(255)" in body


def _live_collation_case_sensitive(backend: Any, namespace: str) -> None:
    from tests.persistence.test_compiled_records_contract import _record_kwargs

    async def _run() -> None:
        async with backend.transactional() as tx:
            await backend.pinakes_records.replace_record(
                tx, **_record_kwargs(namespace=namespace, slug="Guide/Case", subject="upper")
            )
            await backend.pinakes_records.replace_record(
                tx, **_record_kwargs(namespace=namespace, slug="guide/case", subject="lower")
            )
        async with backend.transactional() as tx:
            upper = await backend.pinakes_records.get_record(tx, namespace=namespace, slug="Guide/Case")
            lower = await backend.pinakes_records.get_record(tx, namespace=namespace, slug="guide/case")
            assert upper["subject"] == "upper"
            assert lower["subject"] == "lower"

    import asyncio

    asyncio.get_event_loop().run_until_complete(_run())


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["mysql", "mariadb", "db2"])
async def test_slug_comparison_is_case_sensitive_live(engine: str, tmp_path: Any) -> None:
    """Live MySQL/MariaDB/Db2: slugs differing only by case stay independent."""
    import os

    from tests.persistence.test_compiled_records_contract import (
        DSN_ENVS,
        _close_backend,
        _open_backend,
        _sql,
    )

    env_name = DSN_ENVS[engine][0]
    if not os.environ.get(env_name):
        pytest.skip(f"set {env_name} to run {engine}")
    backend = await _open_backend(engine, tmp_path)
    namespace = "slug-r06-" + uuid.uuid4().hex[:16]
    try:
        async with backend.transactional() as tx:
            from tests.persistence.test_compiled_records_contract import _record_kwargs

            await backend.pinakes_records.replace_record(
                tx, **_record_kwargs(namespace=namespace, slug="Guide/Case", subject="upper")
            )
            await backend.pinakes_records.replace_record(
                tx, **_record_kwargs(namespace=namespace, slug="guide/case", subject="lower")
            )
        async with backend.transactional() as tx:
            upper = await backend.pinakes_records.get_record(tx, namespace=namespace, slug="Guide/Case")
            lower = await backend.pinakes_records.get_record(tx, namespace=namespace, slug="guide/case")
            assert upper["subject"] == "upper"
            assert lower["subject"] == "lower"
    finally:
        try:
            await _sql(backend, "DELETE FROM pinakes_record_sources WHERE namespace = ?", (namespace,))
            await _sql(backend, "DELETE FROM pinakes_record_claims WHERE namespace = ?", (namespace,))
            await _sql(backend, "DELETE FROM pinakes_records WHERE namespace = ?", (namespace,))
        finally:
            await _close_backend(backend)
