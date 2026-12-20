"""NULL-safe peer cursor scope comparison across all six dialects.

The review found that ``load_peer_cursor`` used ``filter_signature IS ?``,
which parses only on SQLite and there behaves identically to ``=`` for
non-NULL operands. On Postgres, MySQL/MariaDB, Oracle and Db2 the statement
raised a syntax error, taking down every federation poll at the first page.
The fix uses a dialect-aware NULL-safe predicate:

* Postgres/SQLite: ``IS NOT DISTINCT FROM ?``
* MySQL/MariaDB: ``<=> ?``
* Oracle/Db2: explicit ``(col = ? OR (col IS NULL AND ? IS NULL))``

These tests verify both the SQL rendering per dialect and the NULL-signature
round-trip behaviour that the old code could not deliver.
"""

from __future__ import annotations

import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.persistence.worker_lifecycle import _Ops
from mnemos.persistence.federation_journal import _peer_cursor_scope_sql, load_peer_cursor, save_peer_cursor


def test_peer_cursor_scope_sql_renders_correctly_for_each_dialect():
    """The predicate text and bind count must line up with _Ops.sql on all six."""
    for dialect in ("sqlite", "postgres", "mysql", "oracle", "db2"):
        predicate, extra = _peer_cursor_scope_sql(dialect)
        template = "SELECT cursor_value FROM federation_peer_cursors WHERE peer_id = ? AND " + predicate
        rendered = _Ops(SimpleNamespace(conn=None), dialect).sql(template)

        # Count the markers in the rendered SQL.
        if dialect == "postgres":
            markers = rendered.count("$")
        elif dialect == "mysql":
            markers = rendered.count("%s")
        elif dialect == "oracle":
            markers = rendered.count(":")
        else:  # sqlite, db2
            markers = rendered.count("?")

        # fetchone is called with (peer_id, signature[, signature for oracle/db2])
        params_wanted = 2 + extra
        assert markers == params_wanted, f"{dialect}: {markers} markers != {params_wanted} params"

        # Verify the predicate shape for each dialect.
        if dialect in {"postgres", "sqlite"}:
            assert "IS NOT DISTINCT FROM" in predicate
        elif dialect == "mysql":
            assert "<=>" in predicate
        else:  # oracle, db2
            assert "filter_signature = ?" in predicate
            assert "filter_signature IS NULL AND ? IS NULL" in predicate


def test_peer_cursor_scope_sql_extra_bind_count():
    """Oracle and Db2 need the signature bound twice; the others once."""
    _, sqlite_extra = _peer_cursor_scope_sql("sqlite")
    _, postgres_extra = _peer_cursor_scope_sql("postgres")
    _, mysql_extra = _peer_cursor_scope_sql("mysql")
    _, oracle_extra = _peer_cursor_scope_sql("oracle")
    _, db2_extra = _peer_cursor_scope_sql("db2")

    assert sqlite_extra == 0
    assert postgres_extra == 0
    assert mysql_extra == 0
    assert oracle_extra == 1
    assert db2_extra == 1


@pytest.mark.asyncio
async def test_null_signature_round_trip_on_sqlite():
    """A NULL filter_signature must round-trip: save NULL, load NULL."""
    from mnemos.persistence.sqlite import SqliteBackend

    with tempfile.TemporaryDirectory() as td:
        backend = SqliteBackend(Path(td) / "test.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        await backend.open()
        try:
            async with backend.transactional() as tx:
                await save_peer_cursor(tx, "peer-null", "null-cursor", None)
            async with backend.transactional() as tx:
                assert await load_peer_cursor(tx, "peer-null", None) == "null-cursor"
                # A non-NULL signature must NOT match the NULL row.
                assert await load_peer_cursor(tx, "peer-null", "scope-a") is None
        finally:
            await backend.close()


@pytest.mark.asyncio
async def test_non_null_signature_still_works():
    """The normal path (non-NULL sha256 signature) behaves identically to ``=``."""
    from mnemos.persistence.sqlite import SqliteBackend

    with tempfile.TemporaryDirectory() as td:
        backend = SqliteBackend(Path(td) / "test.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        await backend.open()
        try:
            async with backend.transactional() as tx:
                await save_peer_cursor(tx, "peer", "cursor-value", "scope-a")
            async with backend.transactional() as tx:
                assert await load_peer_cursor(tx, "peer", "scope-a") == "cursor-value"
                assert await load_peer_cursor(tx, "peer", "scope-b") is None
        finally:
            await backend.close()


@pytest.mark.asyncio
async def test_mixed_null_and_non_null_signatures():
    """A NULL-signature row and a non-NULL-signature row coexist and match independently."""
    from mnemos.persistence.sqlite import SqliteBackend

    with tempfile.TemporaryDirectory() as td:
        backend = SqliteBackend(Path(td) / "test.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        await backend.open()
        try:
            async with backend.transactional() as tx:
                await save_peer_cursor(tx, "peer-a", "cursor-a", None)
                await save_peer_cursor(tx, "peer-b", "cursor-b", "scope-x")
            async with backend.transactional() as tx:
                assert await load_peer_cursor(tx, "peer-a", None) == "cursor-a"
                assert await load_peer_cursor(tx, "peer-b", "scope-x") == "cursor-b"
                # Cross-check: NULL does not match non-NULL, and vice versa.
                assert await load_peer_cursor(tx, "peer-a", "scope-x") is None
                assert await load_peer_cursor(tx, "peer-b", None) is None
        finally:
            await backend.close()
