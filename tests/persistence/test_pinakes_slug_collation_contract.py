"""Case-sensitive Pinakes slug identity across persistence backends."""

from __future__ import annotations

import os
import re
import uuid
from pathlib import Path

import pytest

from tests.persistence.test_compiled_records_contract import (
    BACKENDS,
    DSN_ENVS,
    _close_backend,
    _open_backend,
    _record_kwargs,
    _sql,
)

_TABLES = (
    "pinakes_review",
    "pinakes_review_rejections",
    "pinakes_records",
    "pinakes_record_claims",
    "pinakes_record_sources",
)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", BACKENDS)
async def test_case_distinct_slugs_are_independent(engine, tmp_path):
    if engine != "sqlite" and not os.environ.get(DSN_ENVS[engine][0]):
        pytest.skip(f"set {DSN_ENVS[engine][0]} to run {engine}")
    backend = await _open_backend(engine, tmp_path)
    namespace = "slug-contract-" + uuid.uuid4().hex
    slugs = ("Guide/Case", "guide/case")
    try:
        async with backend.transactional() as tx:
            for i, slug in enumerate(slugs):
                await backend.pinakes_records.replace_record(
                    tx, **_record_kwargs(namespace=namespace, slug=slug, subject=str(i))
                )
                await backend.pinakes_review.record_content_write(
                    tx,
                    namespace=namespace,
                    slug=slug,
                    content_hash=str(i),
                    expected_content_hash=None,
                    create_only=True,
                )
                await backend.pinakes_review.append_rejection(
                    tx, namespace=namespace, slug=slug, revision=1, reason=str(i)
                )
        async with backend.transactional() as tx:
            for i, slug in enumerate(slugs):
                row = await backend.pinakes_records.get_record(tx, namespace=namespace, slug=slug)
                assert row["subject"] == str(i)
                claims = await backend.pinakes_records.list_claims(tx, namespace=namespace, slug=slug)
                sources = await backend.pinakes_records.list_record_sources(tx, namespace=namespace, slug=slug)
                assert len(claims) == len(sources) == 1
                review = await backend.pinakes_review.get(tx, namespace=namespace, slug=slug)
                assert review["content_hash"] == str(i)
                feedback = await backend.pinakes_review.list_rejections(tx, namespace=namespace, slug=slug)
                assert [item["reason"] for item in feedback] == [str(i)]
    finally:
        try:
            for table in (
                "pinakes_record_sources",
                "pinakes_record_claims",
                "pinakes_records",
                "pinakes_review_rejections",
                "pinakes_review",
            ):
                await _sql(backend, f"DELETE FROM {table} WHERE namespace = ?", (namespace,))
        finally:
            await _close_backend(backend)


class _Cursor:
    def __init__(self, collations):
        self.collations = collations
        self.statements = []
        self.current = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def execute(self, sql, params=None):
        self.statements.append((sql, params))
        if params:
            assert len(params) == sql.count("%s") == 2
            assert params[0] == params[1]
            self.current = params[0]

    async def fetchone(self):
        value = self.collations[self.current]
        if isinstance(value, tuple):
            return value
        return (value, value) if value is not None else None


class _Connection:
    def __init__(self, collations):
        self.cur = _Cursor(collations)

    def cursor(self):
        return self.cur


@pytest.mark.asyncio
async def test_mysql_slug_collation_upgrade_is_targeted_and_replay_safe():
    from mnemos.persistence.mysql import _ensure_mysql_pinakes_slug_collation

    conn = _Connection({table: "utf8mb4_unicode_ci" for table in _TABLES})
    await _ensure_mysql_pinakes_slug_collation(conn)
    alters = [sql for sql, _ in conn.cur.statements if sql.startswith("ALTER TABLE")]
    assert len(alters) == len(_TABLES)
    for table, sql in zip(_TABLES, alters):
        assert "MODIFY COLUMN slug" in sql
        assert "MODIFY COLUMN namespace VARCHAR(128)" in sql
        assert f"`{table}`" in sql
        assert "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL" in sql
    conn = _Connection({table: "utf8mb4_bin" for table in _TABLES})
    await _ensure_mysql_pinakes_slug_collation(conn)
    assert not any(sql.startswith("ALTER TABLE") for sql, _ in conn.cur.statements)


@pytest.mark.asyncio
async def test_namespace_only_upgrade():
    from mnemos.persistence.mysql import _ensure_mysql_pinakes_slug_collation

    conn = _Connection(dict.fromkeys(_TABLES, ("utf8mb4_bin", "utf8mb4_unicode_ci")))
    await _ensure_mysql_pinakes_slug_collation(conn)
    alters = [sql for sql, _ in conn.cur.statements if sql.startswith("ALTER TABLE")]
    assert len(alters) == len(_TABLES)
    assert all("MODIFY COLUMN namespace" in sql and "MODIFY COLUMN slug" not in sql for sql in alters)


@pytest.mark.asyncio
async def test_mysql_slug_collation_upgrade_fails_if_column_missing():
    from mnemos.persistence.mysql import _ensure_mysql_pinakes_slug_collation

    conn = _Connection(dict.fromkeys(_TABLES))
    with pytest.raises(RuntimeError, match="Missing slug column"):
        await _ensure_mysql_pinakes_slug_collation(conn)


class _OpenCursor:
    """Recording cursor for a real ``open()``: answers the collation probe."""

    def __init__(self, collation, statements):
        self.collation = collation
        self.statements = statements

    async def execute(self, sql, *params):
        self.statements.append(str(sql))

    async def fetchall(self):
        return []

    async def fetchone(self):
        if "SELECT COLLATION_NAME" in self.statements[-1]:
            return (self.collation, self.collation)
        if "GET_LOCK" in self.statements[-1]:
            return (1,)
        return None


class _OpenConnection:
    def __init__(self, collation, statements):
        self.cur = _OpenCursor(collation, statements)

    def cursor(self):
        return self

    async def __aenter__(self):
        return self.cur

    async def __aexit__(self, *args):
        return None

    async def commit(self):
        return None


class _OpenPool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return self

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ("mysql", "mariadb"))
@pytest.mark.parametrize(
    ("collation", "expected_alters"),
    (("utf8mb4_unicode_ci", len(_TABLES)), ("utf8mb4_bin", 0)),
)
async def test_open_upgrades_pinakes_slug_collation(engine, collation, expected_alters):
    """``open()`` itself must run the upgrade, not only the helper it calls.

    Without the call in ``MysqlBackend.open`` (which ``MariadbBackend.open``
    mirrors) an existing database keeps its case-insensitive slug columns.
    """
    from types import SimpleNamespace

    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend

    statements: list[str] = []
    pool = _OpenPool(_OpenConnection(collation, statements))
    cls = MysqlBackend if engine == "mysql" else MariadbBackend
    backend = cls(pool, SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    await backend.open()

    probes = [sql for sql in statements if "SELECT COLLATION_NAME" in sql]
    assert all("COLUMN_NAME = 'namespace'" in sql and "COLUMN_NAME = 'slug'" in sql for sql in probes)
    assert sum("MODIFY COLUMN namespace" in sql for sql in statements) == expected_alters
    alters = [sql for sql in statements if "MODIFY COLUMN slug" in sql]
    assert len(probes) == len(_TABLES)
    assert len(alters) == expected_alters
    for sql in alters:
        assert "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL" in sql


@pytest.mark.parametrize("engine", ("mysql", "mariadb"))
def test_slug_migrations_cover_all_tables(engine):
    root = Path(__file__).resolve().parents[2]
    sql = (root / "mnemos" / "db_migrations" / f"migrations_{engine}" / "0086_pinakes_slug_collation.sql").read_text()
    for table in _TABLES:
        assert f"ALTER TABLE {table} MODIFY COLUMN slug" in sql
    assert sql.count("COLLATE utf8mb4_bin NOT NULL") == len(_TABLES)


def test_mysql_inline_ddl_declares_binary_slugs():
    """A fresh install must declare the same identity the migration installs."""
    from mnemos.persistence import mysql

    for constant in (
        "_DDL_PINAKES_REVIEW",
        "_DDL_PINAKES_REVIEW_REJECTIONS",
        "_DDL_PINAKES_RECORDS",
        "_DDL_PINAKES_RECORD_CLAIMS",
        "_DDL_PINAKES_RECORD_SOURCES",
    ):
        ddl = getattr(mysql, constant)
        assert re.search(r"namespace\s+VARCHAR\(128\) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL", ddl)
        assert re.search(
            r"slug\s+VARCHAR\(255\) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL",
            ddl,
        ), constant


def test_canonical_slugs_are_lowercase_ascii_so_engine_collation_cannot_merge_them():
    """Every slug that survives the grammar is already collation-neutral.

    Case- and accent-insensitive collations (the MySQL/MariaDB default, and a
    Db2 database created with a UCA collation) can only fold characters the
    grammar already rules out, so two distinct canonical slugs never compare
    equal on any shipped engine.
    """
    from mnemos.domain.pinakes import normalize_slug

    for rejected in ("Guide/Case", "guide/Case", "Café", "guide case", ""):
        with pytest.raises(ValueError):
            normalize_slug(rejected)
    for accepted in ("guide/case", "a_b.c", "0", "x" * 200):
        assert normalize_slug(accepted) == accepted


@pytest.mark.parametrize(
    ("migration", "tables"),
    (
        ("0075_pinakes_review_lifecycle.sql", ("pinakes_review", "pinakes_review_rejections")),
        (
            "0086_pinakes_compiled_records.sql",
            ("pinakes_records", "pinakes_record_claims", "pinakes_record_sources"),
        ),
    ),
)
def test_db2_slug_columns_stay_dialect_plain(migration, tables):
    """Db2 has no per-column COLLATE clause, so its DDL must stay plain.

    Db2 LUW fixes the collating sequence at CREATE DATABASE time (IDENTITY,
    bytewise, for a default Unicode database); only FOR BIT DATA columns
    bypass it. Adding a COLLATE clause here would not parse. The canonical
    slug grammar keeps identity engine-independent instead, so the Db2
    columns carry no collation attribute and the contract above holds.
    """
    root = Path(__file__).resolve().parents[2]
    sql = (root / "mnemos" / "db_migrations" / "migrations_db2" / migration).read_text()
    assert "COLLATE" not in sql
    for table in tables:
        block = re.search(rf"CREATE TABLE {table} \((.*?)\n    \)'", sql, re.S)
        assert block is not None, table
        assert re.search(r"^\s*slug\s+VARCHAR\(255\) NOT NULL,", block.group(1), re.M), table


@pytest.mark.parametrize("engine", ("mysql", "mariadb"))
def test_namespace_migrations(engine):
    directory = Path(__file__).resolve().parents[2] / "mnemos/db_migrations" / f"migrations_{engine}"
    fresh = "".join(next(directory.glob(f"{version}_*.sql")).read_text() for version in ("0076", "0082"))
    upgrade = (directory / "0087_pinakes_namespace_collation.sql").read_text()
    declaration = "VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"
    for table in _TABLES:
        body = fresh.split(f"CREATE TABLE IF NOT EXISTS {table} (")[1].split(";")[0]
        assert "namespace " + declaration in " ".join(body.split())
        assert f"ALTER TABLE {table} MODIFY COLUMN namespace {declaration}" in upgrade


@pytest.fixture(autouse=True)
def _no_history_backfill(monkeypatch):
    """These tests drive ``open()`` with fake connections; the backfill has live tests."""
    from unittest.mock import AsyncMock

    monkeypatch.setattr("mnemos.persistence.version_snapshot.backfill_initial_versions", AsyncMock())
