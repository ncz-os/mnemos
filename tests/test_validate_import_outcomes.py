from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mnemos.portability import charon, mif


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate_exception", [False, True])
async def test_import_skips_existing_rows_and_sidecars(tmp_path, monkeypatch, duplicate_exception):
    rows = [
        dict(
            id=mid, content="note", category="facts", owner_id="alice", namespace="notes",
            group_id="group", permission_mode=600,
        )
        for mid in ["existing", "new"]
    ]
    loaded = charon._LoadedConcepts()
    loaded.extend((dict(row), mif.concept_urn(row["id"]), "", []) for row in rows)
    monkeypatch.setattr(charon, "_load_bundle", lambda _src: loaded)
    monkeypatch.setattr(charon, "_declared_sidecars", lambda manifest: {"memories": "rows", "kg_triples": "kg"})

    def sidecars(src, declared, name, filename):
        if name == "memories":
            return rows
        if name == "kg_triples":
            return [dict(id=mid, memory_id=mid, subject="a", predicate="b", object="c") for mid in ["existing", "new"]]
        return []

    monkeypatch.setattr(charon, "_sidecar_rows", sidecars)
    monkeypatch.setattr(charon, "assert_no_active_deletion_for_scopes", AsyncMock())

    async def insert(tx, **kw):
        if kw["memory_id"] == "existing":
            if duplicate_exception:
                from mnemos.persistence.sqlite import DuplicateMemoryError

                raise DuplicateMemoryError("existing")
            return "INSERT 0 0"
        return "INSERT 0 1"

    @asynccontextmanager
    async def transactional():
        yield object()

    # The stored row is the memory the bundle holds, so its triple is replayed.
    memories = SimpleNamespace(
        insert_memory=insert,
        update_memory=AsyncMock(),
        fetch_memory_by_id=AsyncMock(return_value=dict(rows[0])),
    )
    backend = SimpleNamespace(
        transactional=transactional,
        memories=memories,
        kg_triples=SimpleNamespace(insert_kg_triple=AsyncMock()),
        memory_versions=SimpleNamespace(),
        memory_branches=SimpleNamespace(fetch_memory_branch_heads=AsyncMock(return_value=[])),
        compression=SimpleNamespace(),
    )
    # A trusted restore: the group carried by the file is applied after the
    # insert. An ordinary import assigns ownership itself and has no such
    # follow-up write.
    report = await charon.import_bundle_to_backend(backend, tmp_path, preserve_owner=True)
    assert report["memories_inserted"] == 1 and report["memories_skipped"] == 1
    # The post-insert update applies only to the genuinely inserted row.
    assert [call.args[1] for call in backend.memories.update_memory.await_args_list] == ["new"]
    # The skipped row's identity mapping is recorded BEFORE the insert
    # (charon.py import_bundle_to_backend), so its KG sidecar is resolved
    # and replayed through the duplicate-guarded insert path rather than
    # being silently dropped: both triples are awaited, 'existing' first.
    assert [call.kwargs["memory_id"] for call in backend.kg_triples.insert_kg_triple.await_args_list] == [
        "existing",
        "new",
    ]
