"""Focused tests for MORPHEUS ownership partitioning."""

from __future__ import annotations

import pytest

from mnemos.persistence.morpheus_isolation import partition_consolidation_clusters


class _FakeConnection:
    def __init__(self, rows=None, error=None):
        self.rows = list(rows or [])
        self.error = error
        self.calls = []

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        if self.error:
            raise self.error
        requested = set(params)
        return [row for row in self.rows if row["id"] in requested]


class _FakeTransaction:
    def __init__(self, conn):
        self.conn = conn


@pytest.mark.asyncio
async def test_partitions_by_owner_and_namespace_and_omits_stale_ids(tmp_path):
    assert tmp_path.is_dir()
    conn = _FakeConnection(
        [
            {"id": "a", "owner_id": "alice", "namespace": "one"},
            {"id": "b", "owner_id": "bob", "namespace": "one"},
            {"id": "c", "owner_id": "alice", "namespace": "two"},
        ]
    )
    clusters = [{"cluster_id": 7, "label": "kept", "member_memory_ids": ["c", "a", "b", "stale", "a"]}]

    result = await partition_consolidation_clusters(_FakeTransaction(conn), clusters, dialect="postgres")

    assert result == [
        {"cluster_id": 7, "label": "kept", "member_memory_ids": ["c"]},
        {"cluster_id": 7, "label": "kept", "member_memory_ids": ["a"]},
        {"cluster_id": 7, "label": "kept", "member_memory_ids": ["b"]},
    ]
    sql, params = conn.calls[0]
    assert "ORDER BY id FOR UPDATE" in sql
    assert params == ("a", "b", "c", "stale")


@pytest.mark.asyncio
async def test_empty_and_empty_member_clusters_do_not_query_or_change():
    conn = _FakeConnection()
    clusters = [{"cluster_id": 1, "member_memory_ids": []}, {"cluster_id": 2}]

    result = await partition_consolidation_clusters(_FakeTransaction(conn), clusters, dialect="sqlite")

    assert result == []
    assert conn.calls == []


@pytest.mark.asyncio
async def test_large_id_set_is_sorted_and_batched_at_400():
    ids = [f"m{i:03}" for i in reversed(range(401))]
    conn = _FakeConnection()

    result = await partition_consolidation_clusters(
        _FakeTransaction(conn), [{"member_memory_ids": ids}], dialect="postgres"
    )

    assert result == []
    assert [len(params) for _, params in conn.calls] == [400, 1]
    assert conn.calls[0][1] == tuple(sorted(ids)[:400])
    assert conn.calls[1][1] == tuple(sorted(ids)[400:])


@pytest.mark.asyncio
async def test_sqlite_query_omits_row_lock():
    class Cursor:
        description = [("id",), ("owner_id",), ("namespace",)]

        async def fetchall(self):
            return [("a", "alice", "space")]

        async def close(self):
            pass

    class Connection:
        def __init__(self):
            self.calls = []

        async def execute(self, sql, params):
            self.calls.append((sql, params))
            return Cursor()

    conn = Connection()
    result = await partition_consolidation_clusters(
        _FakeTransaction(conn), [{"member_memory_ids": ["a"]}], dialect="sqlite"
    )

    assert result == [{"member_memory_ids": ["a"]}]
    assert "ORDER BY id" in conn.calls[0][0]
    assert "FOR UPDATE" not in conn.calls[0][0]
    assert conn.calls[0][1] == ("a",)


@pytest.mark.asyncio
async def test_fetch_error_propagates():
    failure = RuntimeError("ownership lookup failed")
    conn = _FakeConnection(error=failure)

    with pytest.raises(RuntimeError, match="ownership lookup failed"):
        await partition_consolidation_clusters(
            _FakeTransaction(conn), [{"member_memory_ids": ["a"]}], dialect="postgres"
        )


@pytest.mark.asyncio
async def test_invalid_cluster_entry_raises_attribute_error():
    conn = _FakeConnection()

    with pytest.raises(AttributeError):
        await partition_consolidation_clusters(_FakeTransaction(conn), [None], dialect="postgres")

    assert conn.calls == []
