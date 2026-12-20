"""Tests for scripts/db2_apply_migration.py.

Import the script as a module via importlib from its path to avoid side-effects
from __init__ imports. Tests use fakes and never touch a real database.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


def _load_script():
    repo_root = Path(__file__).resolve().parents[1]
    script_path = repo_root / "scripts" / "db2_apply_migration.py"
    spec = importlib.util.spec_from_file_location("db2_apply_migration", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    # Prevent the script from inserting repo_root into sys.path twice
    with patch.object(sys, "path", sys.path):
        spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def mod():
    return _load_script()


def test_split_statements_basic(mod):
    sql = "CREATE TABLE t1 (id INT)@\nINSERT INTO t1 VALUES (1)@"
    stmts = mod._split_statements(sql)
    assert len(stmts) == 2
    assert "CREATE TABLE t1" in stmts[0]
    assert "INSERT INTO t1" in stmts[1]


def test_split_statements_trailing_at(mod):
    sql = "CREATE TABLE t2 (id INT)@"
    stmts = mod._split_statements(sql)
    assert len(stmts) == 1
    assert stmts[0].strip().endswith("CREATE TABLE t2 (id INT)")


def test_split_statements_comments_skipped(mod):
    sql = "-- comment\n--#SET TERMINATOR @\n\n-- only comments@\nCREATE TABLE t3 (id INT)@"
    stmts = mod._split_statements(sql)
    # comment-only block should be skipped
    assert len(stmts) == 1
    assert "CREATE TABLE t3" in stmts[0]


def test_split_statements_inline_comment_preserved(mod):
    sql = "CREATE TABLE t4 (id INT) -- comment\n@"
    stmts = mod._split_statements(sql)
    assert len(stmts) == 1
    assert "-- comment" in stmts[0]


def test_split_statements_no_trailing_terminator(mod):
    sql = "CREATE TABLE t5 (id INT)\nINSERT INTO t5 VALUES (1)"
    stmts = mod._split_statements(sql)
    assert len(stmts) == 1
    assert "CREATE TABLE t5" in stmts[0]
    assert "INSERT INTO t5" in stmts[0]


def test_default_build_parallelism_minimum(mod):
    with patch("os.cpu_count", return_value=1):
        val = mod._default_build_parallelism()
    assert val == 2


def test_default_build_parallelism_scaling(mod):
    with patch("os.cpu_count", return_value=8):
        val = mod._default_build_parallelism()
    # 8 * 0.75 = 6
    assert val == 6


def test_default_build_parallelism_none_cores(mod):
    with patch("os.cpu_count", return_value=None):
        val = mod._default_build_parallelism()
    # fallback to 4 cores -> 3
    assert val == 3


@pytest.mark.asyncio
async def test_apply_template_substitution_and_benign_skip(mod):
    # Fake path object
    fake_path = MagicMock(spec=Path)
    sql_content = (
        "CREATE TABLE t (id INT)@\n"
        "CREATE TABLE t (id INT)@\n"  # duplicate to trigger benign
        "SELECT 1@"
    )
    fake_path.read_text.return_value = sql_content
    fake_path.name = "test.sql"

    # Fake DB objects
    fake_cursor = AsyncMock()
    # First execute succeeds, second raises benign SQLSTATE, third succeeds
    fake_cursor.execute.side_effect = [
        None,
        Exception("SQLSTATE 42710: object already exists"),
        None,
    ]
    fake_cursor.close = AsyncMock()

    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_conn.commit = AsyncMock()
    fake_conn.__aenter__ = AsyncMock(return_value=fake_conn)
    fake_conn.__aexit__ = AsyncMock(return_value=False)

    fake_pool = MagicMock()
    fake_pool.acquire.return_value = fake_conn
    fake_pool.close = AsyncMock()

    async def fake_create_pool(*args, **kwargs):
        return fake_pool

    with patch("mnemos.persistence.db2.create_db2_pool", fake_create_pool):
        # Run apply
        await mod._apply("db2://x", fake_path, embedding_dim=384, pct_comp=10, build_parallelism=2, build_mem_budget=1)

    # Verify execute called three times
    assert fake_cursor.execute.await_count == 3
    # Verify commit called
    assert fake_conn.commit.await_count == 1
    # Verify pool closed
    assert fake_pool.close.await_count == 1


@pytest.mark.asyncio
async def test_apply_raises_on_non_benign_error(mod):
    fake_path = MagicMock(spec=Path)
    fake_path.read_text.return_value = "CREATE TABLE t (id INT)@"
    fake_path.name = "test.sql"

    fake_cursor = AsyncMock()
    fake_cursor.execute.side_effect = Exception("SQLSTATE 23505: unique violation")
    fake_cursor.close = AsyncMock()

    fake_conn = MagicMock()
    fake_conn.cursor.return_value = fake_cursor
    fake_conn.commit = AsyncMock()
    fake_conn.__aenter__ = AsyncMock(return_value=fake_conn)
    fake_conn.__aexit__ = AsyncMock(return_value=False)

    fake_pool = MagicMock()
    fake_pool.acquire.return_value = fake_conn
    fake_pool.close = AsyncMock()

    async def fake_create_pool(*args, **kwargs):
        return fake_pool

    with patch("mnemos.persistence.db2.create_db2_pool", fake_create_pool):
        with pytest.raises(Exception) as excinfo:
            await mod._apply("db2://x", fake_path)
        assert "23505" in str(excinfo.value)

    # Pool should still be closed
    assert fake_pool.close.await_count == 1
