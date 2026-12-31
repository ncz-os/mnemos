"""The vector read of an audit snapshot, per engine."""

from types import SimpleNamespace

import pytest

from mnemos.persistence.worker_lifecycle import _Ops, audit_embedding_select, select_memory_row


def _ops(dialect: str, server_version: str = "") -> _Ops:
    return _Ops(SimpleNamespace(conn=SimpleNamespace(server_version=server_version)), dialect)


@pytest.mark.parametrize("dialect", ["sqlite", "postgres", "oracle", "db2"])
def test_engines_with_a_readable_column_select_it_directly(dialect):
    assert audit_embedding_select(_ops(dialect)) == "embedding"


def test_mysql_reads_the_stored_bytes_in_base64():
    assert audit_embedding_select(_ops("mysql", "9.1.0")) == "TO_BASE64(embedding) AS embedding"


def test_mariadb_reads_the_vector_from_its_join_table():
    item = audit_embedding_select(_ops("mysql", "11.8.2-MariaDB"))
    assert "memory_embeddings" in item
    assert "TO_BASE64" in item
    assert item.endswith("AS embedding")


class _CatalogOps(_Ops):
    def __init__(self, columns):
        super().__init__(SimpleNamespace(conn=SimpleNamespace(server_version="9.1.0")), "mysql")
        self.columns = columns
        self.statements: list[str] = []

    async def fetchall(self, sql, *params):
        return self.columns

    async def fetchone(self, sql, *params):
        self.statements.append(sql)
        return {"id": params[0]}


@pytest.mark.asyncio
async def test_mysql_row_read_lists_columns_and_converts_the_vector():
    ops = _CatalogOps(
        [
            {"column_name": "id", "data_type": "varchar"},
            {"column_name": "embedding", "data_type": "vector"},
        ]
    )
    row = await select_memory_row(ops, "WHERE id = ?", "mem_1")
    assert row == {"id": "mem_1"}
    assert ops.statements == ["SELECT `id`, TO_BASE64(`embedding`) AS `embedding` FROM memories WHERE id = ?"]


@pytest.mark.asyncio
async def test_mariadb_archive_reads_stored_bytes_under_lock():
    from unittest.mock import AsyncMock

    from mnemos.audit.route_helper import normalize_embedding

    ops = _CatalogOps([])
    ops.conn.server_version = "11.8.2-MariaDB"
    ops.scalar = AsyncMock(return_value="AQCAPw==")
    row = await select_memory_row(ops, "WHERE id = ? FOR UPDATE", "mem_1")
    ops.scalar.assert_awaited_once_with(
        "SELECT TO_BASE64(embedding) FROM memory_embeddings WHERE memory_id = ? FOR UPDATE", "mem_1"
    )
    assert normalize_embedding(row["embedding"]) == b"\x01\x00\x80\x3f"


@pytest.mark.asyncio
async def test_mysql_row_read_refuses_an_unexpected_column_name():
    ops = _CatalogOps([{"column_name": "id` FROM x; --", "data_type": "varchar"}])
    with pytest.raises(RuntimeError):
        await select_memory_row(ops, "WHERE id = ?", "mem_1")
    assert ops.statements == []
