"""Unit tests for the bounded audit-key lookup on every engine (MNEMOS 8).

``MemoryRepository.get_memory_by_audit_key`` resolves an audit key — the
first 16 bytes of ``sha256(memory_id)`` — to one memory row. It must be
bounded: one SQL statement with the key as a bind parameter, never a paged
walk through the caller's visible memory set.

These tests run everywhere with fakes. For each engine they assert:

* a matching candidate is re-verified in Python and the row comes back from
  ``get_memory`` with ``visibility`` and ``include_archived`` forwarded;
* a non-matching or malformed key issues no SQL hit, returns ``None``, and
  never calls ``get_memory``;
* the SQL contains the engine's native digest function and carries the key
  only as a bound parameter, never as literal text in the statement.

The live-server contract lives in
``tests/persistence/test_audit_key_lookup_contract.py``.
"""

from __future__ import annotations

import hashlib
import importlib
import inspect
from types import SimpleNamespace

import pytest

from mnemos.persistence.visibility import VisibilityFilter
from mnemos.persistence.base import (
    AUDIT_KEY_WIDTH,
    MemoryRepository,
    audit_key_bytes,
    memory_id_audit_key,
)


def _digest(memory_id: str) -> bytes:
    return hashlib.sha256(memory_id.encode("utf-8")).digest()[:AUDIT_KEY_WIDTH]


# ── the shared key helpers ────────────────────────────────────────────────────


def test_audit_key_matches_the_audit_chain_key():
    from mnemos.audit.route_helper import memory_id_to_audit_bytes

    for memory_id in ("plain", "with space", "üñïcode-id", "0" * 36):
        assert memory_id_audit_key(memory_id) == memory_id_to_audit_bytes(memory_id)
        assert memory_id_audit_key(memory_id) == _digest(memory_id)
    # A non-string id hashes its text form, exactly like the chain does.
    assert memory_id_audit_key(42) == _digest("42")


@pytest.mark.parametrize(
    "value, expected",
    [
        (b"\x01\x02" * 8, b"\x01\x02" * 8),
        (bytearray(range(16)), bytes(range(16))),
        (memoryview(bytearray(range(16))), bytes(range(16))),
        (bytes(range(16)).hex(), bytes(range(16))),
        ("not-hex", b""),
        (bytes(range(15)), b""),
        (b"\xff" * 32, b""),
        (12345, b""),
        (None, b""),
    ],
)
def test_audit_key_bytes_normalizes(value, expected):
    assert audit_key_bytes(value) == expected


def test_lookup_is_abstract_on_the_abc():
    assert "get_memory_by_audit_key" in MemoryRepository.__abstractmethods__


# ── fakes ─────────────────────────────────────────────────────────────────────


class _Call:
    def __init__(self, value=None):
        self.value = value
        self.calls = []

    async def __call__(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return self.value


class _SqliteCursor:
    def __init__(self, rows):
        self._rows = rows

    async def fetchall(self):
        return self._rows

    async def close(self):
        pass


class _SqliteConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))
        return _SqliteCursor(self.rows)


class _CursorCtx:
    """Both shapes in one: awaitable cursor (Oracle/Db2) and async context
    manager (MySQL), so each fake connection can hand out what its engine's
    repository code expects."""

    def __init__(self, cursor):
        self._cursor = cursor

    def __await__(self):
        async def _return():
            return self._cursor

        return _return().__await__()

    async def __aenter__(self):
        return self._cursor

    async def __aexit__(self, *exc):
        pass


class _MysqlCursor:
    def __init__(self, rows, executed=None):
        self._rows = rows
        self.executed = [] if executed is None else executed

    @property
    def description(self):
        return [("id",)]

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def close(self):
        pass


class _MysqlConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def cursor(self):
        return _CursorCtx(_MysqlCursor(self.rows, self.executed))

    async def fetch(self, sql, *params):
        self.executed.append((sql, params))
        return []


class _AsyncCursor:
    """Cursor for the Oracle-shaped async driver (execute/fetchall/close)."""

    def __init__(self, rows, executed=None):
        self._rows = rows
        self.executed = [] if executed is None else executed

    async def execute(self, sql, params=None):
        self.executed.append((sql, params))

    async def fetchall(self):
        return self._rows

    async def close(self):
        pass


class _OracleConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def cursor(self):
        return _CursorCtx(_AsyncCursor(self.rows, self.executed))


def _vis() -> VisibilityFilter:
    """A root-read filter; the fakes only record it, never interpret it."""
    return VisibilityFilter.for_read(
        SimpleNamespace(user_id="reader", namespace="default", role="root", group_ids=[]),
        namespace=None,
        include_secrets=True,
    )


def _pg_conn(rows):
    return SimpleNamespace(fetch=_Call(rows))


def _args(call):
    """The positional arguments of a recorded fake call."""
    return call[0]


def _kwargs(call):
    """The keyword arguments of a recorded fake call."""
    return call[1]


# ── per-engine cases ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sqlite_lookup_is_bounded_and_verified():
    from mnemos.persistence.sqlite import SqliteMemoryRepository

    repo = object.__new__(SqliteMemoryRepository)
    conn = _SqliteConn([{"id": "other"}, {"id": "target"}])
    repo._conn = lambda tx: conn
    repo.get_memory = _Call({"id": "target"})

    result = await repo.get_memory_by_audit_key(None, _digest("target"), visibility=_vis(), include_archived=True)

    assert result == {"id": "target"}
    assert len(conn.executed) == 1, "one bounded read, no paging loop"
    _, kwargs = repo.get_memory.calls[0]
    assert kwargs["visibility"] == _vis()
    assert kwargs["include_archived"] is True
    # The predicate is SQL over the stored column, and the key is a bind:
    # it never appears as literal text, and no id is hashed in Python first.
    sql, params = conn.executed[0]
    assert "memories.audit_key = ?" in sql or "audit_key = ?" in sql
    assert params[0] == _digest("target").hex()
    assert _digest("target").hex() not in sql  # bound, never interpolated
    assert "LIMIT" not in sql, "no candidate window: the query returns the match"


@pytest.mark.asyncio
async def test_sqlite_visibility_params_follow_the_key_bind():
    """The key is bound first; the visibility clause's params come after it.

    SQLite binds positionally, so a filter that emits placeholders must not
    push the key out of slot one — that would compare the key against an
    owner id and return whatever the filter matched.
    """
    from mnemos.persistence.sqlite import SqliteMemoryRepository

    repo = object.__new__(SqliteMemoryRepository)
    conn = _SqliteConn([])
    repo._conn = lambda tx: conn
    repo.get_memory = _Call(None)

    visibility = VisibilityFilter.for_read(
        SimpleNamespace(user_id="reader", namespace="default", role="user", group_ids=["eng"]),
        namespace="default",
    )
    await repo.get_memory_by_audit_key(None, _digest("target"), visibility=visibility)

    sql, params = conn.executed[0]
    assert params[0] == _digest("target").hex()
    assert "audit_key = ?" in sql
    # Whatever the filter rendered, its values sit after the key.
    assert sql.count("?") == len(params)


@pytest.mark.asyncio
async def test_sqlite_lookup_miss_and_malformed_key():
    from mnemos.persistence.sqlite import SqliteMemoryRepository

    repo = object.__new__(SqliteMemoryRepository)
    conn = _SqliteConn([{"id": "target"}])
    repo._conn = lambda tx: conn
    repo.get_memory = _Call({"id": "target"})

    assert await repo.get_memory_by_audit_key(None, _digest("other"), visibility=_vis()) is None
    assert repo.get_memory.calls == []
    assert await repo.get_memory_by_audit_key(None, b"short", visibility=_vis()) is None


@pytest.mark.asyncio
async def test_postgres_uses_native_sha256_and_binds_the_key(monkeypatch):
    import mnemos.persistence.postgres as pg_mod
    from mnemos.persistence.postgres import PostgresMemoryRepository

    repo = object.__new__(PostgresMemoryRepository)
    repo.get_memory = _Call({"id": "target"})
    conn = _pg_conn([{"id": "target"}])
    monkeypatch.setattr(pg_mod, "_postgres_tx", lambda tx: SimpleNamespace(conn=conn))

    key = _digest("target")
    result = await repo.get_memory_by_audit_key(None, key, visibility=_vis(), include_archived=True)

    assert result == {"id": "target"}
    sql, *params = _args(conn.fetch.calls[0])
    assert "sha256(convert_to(id::text, 'UTF8'))" in sql
    assert key.hex() not in sql, "the key is bound, never inlined"
    assert params[0] == key
    _, kwargs = repo.get_memory.calls[0]
    assert kwargs["visibility"] == _vis()
    assert kwargs["include_archived"] is True


@pytest.mark.asyncio
async def test_postgres_reverifies_sql_candidates(monkeypatch):
    """A candidate the SQL returned but Python disagrees with is not trusted."""
    import mnemos.persistence.postgres as pg_mod
    from mnemos.persistence.postgres import PostgresMemoryRepository

    repo = object.__new__(PostgresMemoryRepository)
    repo.get_memory = _Call({"id": "target"})
    conn = _pg_conn([{"id": "target"}])
    monkeypatch.setattr(pg_mod, "_postgres_tx", lambda tx: SimpleNamespace(conn=conn))

    assert await repo.get_memory_by_audit_key(None, _digest("other"), visibility=_vis()) is None
    assert repo.get_memory.calls == []
    assert await repo.get_memory_by_audit_key(None, b"", visibility=_vis()) is None
    assert len(conn.fetch.calls) == 1


@pytest.mark.asyncio
async def test_mysql_uses_sha2_and_unhex(monkeypatch):
    from mnemos.persistence.mysql import MysqlMemoryRepository

    repo = object.__new__(MysqlMemoryRepository)
    repo.get_memory = _Call({"id": "target"})
    conn = _MysqlConn([("target",)])

    class _Tx:
        def __init__(self, connection):
            self.conn = connection

    result = await repo.get_memory_by_audit_key(_Tx(conn), _digest("target"), visibility=_vis(), include_archived=True)
    assert result == {"id": "target"}
    sql, params = conn.executed[0]
    assert "SHA2(id, 256)" in sql
    assert "UNHEX(" in sql
    assert params[0] == _digest("target").hex()
    assert _digest("target").hex() not in sql  # bound, never interpolated
    _, kwargs = repo.get_memory.calls[0]
    assert kwargs["include_archived"] is True


@pytest.mark.asyncio
async def test_mariadb_shares_the_mysql_lookup():
    from mnemos.persistence.mariadb import MariadbMemoryRepository
    from mnemos.persistence.mysql import MysqlMemoryRepository

    assert MariadbMemoryRepository.get_memory_by_audit_key is (MysqlMemoryRepository.get_memory_by_audit_key)


@pytest.mark.asyncio
async def test_oracle_uses_standard_hash(monkeypatch):
    import mnemos.persistence.oracle as oracle_mod
    from mnemos.persistence.oracle import OracleMemoryRepository

    repo = object.__new__(OracleMemoryRepository)
    repo.get_memory = _Call({"id": "target"})
    conn = _OracleConn([("target",)])
    monkeypatch.setattr(oracle_mod, "_conn_from_tx", lambda tx: conn)

    key = _digest("target")
    result = await repo.get_memory_by_audit_key(None, key, visibility=_vis(), include_archived=True)

    assert result == {"id": "target"}
    sql, params = conn.executed[0]
    assert "STANDARD_HASH(m.id, 'SHA256')" in sql
    assert "UTL_RAW.SUBSTR(" in sql
    # The bind is the key as bytes: STANDARD_HASH and UTL_RAW.SUBSTR yield a
    # RAW, and oracledb binds bytes to RAW, so both sides of "=" are RAW.
    assert params["audit_key"] == key
    assert isinstance(params["audit_key"], bytes)
    assert len(params["audit_key"]) == AUDIT_KEY_WIDTH
    assert key.hex() not in sql
    _, kwargs = repo.get_memory.calls[0]
    assert kwargs["visibility"] == _vis()


@pytest.mark.asyncio
async def test_db2_uses_two_argument_hash(monkeypatch):
    import mnemos.persistence.db2 as db2_mod
    from mnemos.persistence.db2 import _BIND_RE, Db2MemoryRepository, _adapt_oracle_to_db2

    repo = object.__new__(Db2MemoryRepository)
    repo.get_memory = _Call({"id": "target"})
    conn = _OracleConn([("target",)])
    monkeypatch.setattr(db2_mod, "_conn_from_tx", lambda tx: conn)

    key = _digest("target")
    result = await repo.get_memory_by_audit_key(None, key, visibility=_vis(), include_archived=True)

    assert result == {"id": "target"}
    sql, params = conn.executed[0]
    # The two-argument HASH with algorithm 2 is Db2 LUW's SHA-256:
    # HASH_SHA256 does not exist on LUW (SQL0440N). The id column is
    # VARCHAR(100), so no CLOB cast is needed and the digest is exact.
    assert "HASH(m.id, 2)" in sql
    assert "HASH_SHA256" not in sql
    assert "SUBSTR(" in sql
    assert "FOR BIT DATA" not in sql
    # Db2's HASH returns the raw digest as VARBINARY, so the leading bytes
    # are hex-encoded server-side and compared with the key's lowercase hex
    # form: character to character, never bytes against a character value.
    assert f"LOWER(HEX(SUBSTR(HASH(m.id, 2), 1, {AUDIT_KEY_WIDTH})))" in sql
    assert "FOR BIT DATA" not in sql
    # The statement is Db2-native: no Oracle named binds for the compat
    # layer to translate, and the key is the first positional bind.
    assert not _BIND_RE.search(sql)
    assert isinstance(params, tuple)
    assert params[0] == key.hex()
    assert isinstance(params[0], str)
    # Db2's compatibility cursor accepts the statement unchanged.
    adapted_sql, adapted_params = _adapt_oracle_to_db2(sql, params)
    assert adapted_sql == sql
    assert adapted_params == params
    _, kwargs = repo.get_memory.calls[0]
    assert kwargs["visibility"] == _vis()


@pytest.mark.asyncio
async def test_abstract_method_is_declared_and_a_plain_abstract_stub():
    """The base class only declares the lookup; it runs no SQL of its own.

    An abstract method is not a fallback implementation: calling it on the
    base class must not resolve anything, so every engine that serves the
    audit route has to supply its own bounded query.
    """
    from mnemos.persistence.base import MemoryRepository

    assert "get_memory_by_audit_key" in MemoryRepository.__abstractmethods__
    assert "get_memory_by_audit_key" not in MemoryRepository.__dict__.get("__concrete__", {})
    # Every shipped engine overrides it with its own implementation.
    for module_name, class_name in (
        ("mnemos.persistence.sqlite", "SqliteMemoryRepository"),
        ("mnemos.persistence.postgres", "PostgresMemoryRepository"),
        ("mnemos.persistence.mysql", "MysqlMemoryRepository"),
        ("mnemos.persistence.oracle", "OracleMemoryRepository"),
        ("mnemos.persistence.db2", "Db2MemoryRepository"),
    ):
        module = importlib.import_module(module_name)
        impl = getattr(module, class_name).get_memory_by_audit_key
        assert impl is not MemoryRepository.get_memory_by_audit_key, f"{class_name} does not override the lookup"


@pytest.mark.asyncio
async def test_oracle_module_imports_its_audit_key_helpers():
    """The Oracle module resolves the shared audit-key names at import time."""
    import mnemos.persistence.oracle as oracle_mod

    assert oracle_mod.AUDIT_KEY_WIDTH == AUDIT_KEY_WIDTH
    assert oracle_mod.audit_key_bytes is audit_key_bytes
    assert oracle_mod.memory_id_audit_key is memory_id_audit_key


@pytest.mark.asyncio
async def test_db2_module_exports_the_compat_helpers_the_lookup_relies_on():
    """Db2's lookup emits native SQL that its own compat layer leaves alone.

    The compat cursor rewrites Oracle-flavoured SQL and reorders named
    binds; the lookup statement must already be in that final shape, which
    is what ``_BIND_RE`` and ``_adapt_oracle_to_db2`` let a test prove.
    """
    import re

    import mnemos.persistence.db2 as db2_mod

    assert isinstance(db2_mod._BIND_RE, re.Pattern)
    assert callable(db2_mod._adapt_oracle_to_db2)
    # A statement with no named binds comes back unchanged, with params
    # in the order the repository passed them.
    sql = f"SELECT m.id FROM memories m WHERE SUBSTR(HASH(m.id, 2), 1, {AUDIT_KEY_WIDTH * 2}) = ?"
    params = ("00" * AUDIT_KEY_WIDTH,)
    assert db2_mod._adapt_oracle_to_db2(sql, params) == (sql, params)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "module, class_name",
    [
        ("mnemos.persistence.sqlite", "SqliteMemoryRepository"),
        ("mnemos.persistence.postgres", "PostgresMemoryRepository"),
        ("mnemos.persistence.mysql", "MysqlMemoryRepository"),
        ("mnemos.persistence.mariadb", "MariadbMemoryRepository"),
        ("mnemos.persistence.oracle", "OracleMemoryRepository"),
        ("mnemos.persistence.db2", "Db2MemoryRepository"),
    ],
)
async def test_every_engine_overrides_the_abc(module, class_name):
    import importlib

    cls = getattr(importlib.import_module(module), class_name)
    override = inspect.getattr_static(cls, "get_memory_by_audit_key")
    signature = inspect.signature(override)
    assert list(signature.parameters) == [
        "self",
        "tx",
        "audit_key",
        "visibility",
        "include_archived",
    ]
    assert signature.parameters["include_archived"].default is False
