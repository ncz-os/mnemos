"""_retype_embedding_column must keep NOT NULL (MariaDB VECTOR indexes require it)."""

import asyncio

from mnemos.persistence import mysql


class _Cursor:
    def __init__(self, log, nullable):
        self.log, self.nullable = log, nullable

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=None):
        self.log.append(sql)

    async def fetchone(self):
        return (self.nullable,)


class _Conn:
    def __init__(self, nullable):
        self.log, self.nullable = [], nullable

    def cursor(self):
        return _Cursor(self.log, self.nullable)


def _alter(nullable):
    conn = _Conn(nullable)
    asyncio.run(mysql._retype_embedding_column(conn, "memory_embeddings", "embedding", 1024))
    return [s for s in conn.log if s.startswith("ALTER")][0]


def test_not_null_column_stays_not_null():
    assert _alter("NO").endswith("VECTOR(1024) NOT NULL")


def test_nullable_column_stays_nullable():
    assert _alter("YES").endswith("VECTOR(1024)")
