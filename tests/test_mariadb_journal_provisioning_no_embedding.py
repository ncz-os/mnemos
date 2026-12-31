"""MariaDB validates trigger bodies when they are created, so no statement
issued for a dedicated-embeddings node may mention a memories.embedding column."""
import asyncio
import re

from mnemos.persistence import mysql


class _Cursor:
    def __init__(self):
        self.statements = []

    def cursor(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, statement):
        self.statements.append(statement)

    async def fetchall(self):
        return []


def _statements(separate_embeddings):
    conn = _Cursor()
    asyncio.run(mysql._ensure_mysql_federation_journal(conn, separate_embeddings=separate_embeddings))
    return conn.statements


def test_dedicated_embeddings_provisioning_never_references_memories_embedding():
    bad = [
        re.sub(r"\s+", " ", s)[:80]
        for s in _statements(True)
        if re.search(r"\b(?:OLD|NEW)\.embedding\b", s) and "memory_embeddings" not in s.split("FOR EACH ROW")[0]
    ]
    assert not bad, bad


def test_mysql_provisioning_keeps_the_embedding_comparison():
    assert any("OLD.embedding" in s for s in _statements(False))
