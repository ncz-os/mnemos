"""Postgres repack existence-check tests (driver-free).

``PostgresBackend.repack_tables`` skips tables that do not exist, decided by
``SELECT to_regclass($1)``. ``to_regclass`` folds an *unquoted* identifier to
lowercase, so the check must receive the same quoted form ``repack_sql`` puts
in the rewrite statement — otherwise a mixed-case table (which ``repack_sql``
accepts and quotes, e.g. ``REPACK "MixedCase"``) is silently skipped while the
rewrite would have targeted it.

These unit tests pin, without a live server:

* the existence probe receives the fully quoted identifier (each part of a
  ``schema.name`` quoted), matching the identifier inside the generated
  statement;
* a table the probe reports missing is skipped and never rewritten;
* a table the probe reports present is rewritten with the statement
  ``repack_sql`` generated.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import pytest

from mnemos.persistence import postgres as pg_module

PG19 = 190000


class _FakeConn:
    """asyncpg-style connection recording the existence probe and the rewrite."""

    def __init__(self, existing: set[str]) -> None:
        # Maps the raw table name to whether to_regclass should find it.
        self._existing = existing
        self.probe_calls: list[tuple[str, tuple]] = []
        self.executed: list[str] = []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.probe_calls.append((sql, args))
        # Model the server's identifier resolution: a quoted identifier keeps
        # its case; an unquoted one is folded to lowercase. This is exactly
        # the asymmetry the production check must not fall into.
        ident = args[0]
        name = ident.replace('"', "") if ident.startswith('"') else ident.lower()
        return name if name in self._existing else None

    async def execute(self, sql: str, *args: Any) -> str:
        self.executed.append(sql)
        return "REPACK"


def _backend(conn: _FakeConn, monkeypatch: pytest.MonkeyPatch) -> Any:
    """A PostgresBackend holding the fake connection, with repack enabled."""

    @asynccontextmanager
    async def _borrow(pool: Any, *, bounded_release: bool = False):
        yield conn

    monkeypatch.setattr(pg_module, "borrow_connection", _borrow)
    backend = object.__new__(pg_module.PostgresBackend)
    backend._replica_mode = False
    backend._server_version_num = PG19
    backend._pool = conn  # the fake doubles as the pool handle
    return backend


@pytest.mark.asyncio
async def test_existence_probe_quotes_a_mixed_case_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mixed-case table is probed with its quoted identifier, not folded."""
    conn = _FakeConn(existing={"MixedCase"})
    backend = _backend(conn, monkeypatch)

    ran = await backend.repack_tables(["MixedCase"], concurrently=True)

    assert len(conn.probe_calls) == 1
    probe_sql, probe_params = conn.probe_calls[0]
    assert probe_sql == "SELECT to_regclass($1)"
    # The probe must carry the quoted identifier — the unquoted ``MixedCase``
    # would fold to ``mixedcase`` and miss the table.
    assert probe_params == ('"MixedCase"',)
    # The rewrite ran with the statement repack_sql generated for it.
    assert ran == [("MixedCase", 'REPACK (CONCURRENTLY) "MixedCase"')]
    assert conn.executed == ['REPACK (CONCURRENTLY) "MixedCase"']


@pytest.mark.asyncio
async def test_probe_identifier_matches_the_statement_identifier(monkeypatch: pytest.MonkeyPatch) -> None:
    """The check and the rewrite agree on the identifier, by construction."""
    conn = _FakeConn(existing={"memories", "schema.MyTable"})
    backend = _backend(conn, monkeypatch)

    ran = await backend.repack_tables(["memories", "schema.MyTable"], concurrently=True)

    probed = [params[0] for _sql, params in conn.probe_calls]
    assert probed == ['"memories"', '"schema"."MyTable"']
    # Each probed identifier is exactly the quoted name the statement ends with.
    for table, statement in ran:
        assert statement.rsplit(" ", 1)[1] in probed


@pytest.mark.asyncio
async def test_missing_table_is_skipped_not_rewritten(monkeypatch: pytest.MonkeyPatch) -> None:
    """A table to_regclass reports absent is skipped: no rewrite, no entry."""
    conn = _FakeConn(existing=set())
    backend = _backend(conn, monkeypatch)

    ran = await backend.repack_tables(["no_such_table"], concurrently=True)

    assert ran == []
    assert conn.executed == []
    assert len(conn.probe_calls) == 1
