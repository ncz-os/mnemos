"""Where a memory write lands, and what it attaches to.

* An update that turns a row into a credential record moves it to the vault
  namespace, whichever field the credential arrives in, and records the row's
  own namespace as the original.
* A create whose id is taken writes nothing and reports the conflict.

SQLite always; each other engine when its DSN variable is set.
"""

from __future__ import annotations

import pytest
import pytest_asyncio
from fastapi import HTTPException, Response

import mnemos.api.routes.memories as memories
import mnemos.core.lifecycle as lc
from mnemos.api.dependencies import UserContext
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.domain.models import BulkCreateRequest, MemoryCreateRequest, MemoryUpdateRequest
from mnemos.persistence.base import DuplicateMemoryError
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.persistence.test_memory_origin_contract import live_backend as live_backend
from tests.test_metadata_update_keeps_server_keys import _add, _alice, _noop_async, _patch, _stored

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
TOKEN = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"[:36]
CITATION = {
    "@type": "Citation",
    "citationType": "paper",
    "citationRole": "supports",
    "title": f"token {TOKEN}",
    "url": "https://example.com/paper.pdf",
}


@pytest_asyncio.fixture
async def store(live_backend, monkeypatch):
    monkeypatch.setattr(lc, "_persistence_backend", live_backend, raising=False)
    monkeypatch.setattr(memories, "_backend_or_503", lambda: live_backend)
    for name in ("_get_embedding", "_publish_nats_with_timeout", "_invalidate_caches_after_mutation"):
        monkeypatch.setattr(memories, name, _noop_async)
    monkeypatch.setattr(memories, "_schedule_outbox_deliveries", lambda _ids: None)
    return live_backend


async def _row(instance, memory_id: str) -> dict:
    async with instance.transactional() as tx:
        return dict(await instance.memories.get_memory(tx, memory_id, visibility=ROOT))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {"metadata": {"note": TOKEN}},
        {"metadata": {"deep": {"list": [TOKEN]}}},
        {"citations": [CITATION]},
        {"verbatim_content": TOKEN},
        {"content": TOKEN},
    ],
    ids=["metadata", "nested-metadata", "citations", "verbatim", "content"],
)
async def test_update_moves_a_credential_record_to_the_vault(store, fields):
    memory_id = await _add(store, {"kept": "yes"})
    response = await memories.update_memory(memory_id, MemoryUpdateRequest(**fields), user=_alice())
    assert (await _row(store, memory_id))["namespace"] == VAULT_NAMESPACE
    assert (await _stored(store, memory_id))["secret_original_namespace"] == "team"
    assert TOKEN not in response.model_dump_json()


@pytest.mark.asyncio
async def test_update_records_the_namespace_of_the_row(store):
    memory_id = await _add(store, {})
    operator = UserContext(user_id="root", group_ids=[], role="root", namespace="operations", authenticated=True)
    await memories.update_memory(memory_id, MemoryUpdateRequest(content=TOKEN), user=operator)
    assert (await _stored(store, memory_id))["secret_original_namespace"] == "team"


@pytest.mark.asyncio
async def test_plain_metadata_update_stays_in_its_namespace(store):
    memory_id = await _add(store, {})
    await _patch(memory_id, metadata={"note": "an ordinary value"})
    assert (await _row(store, memory_id))["namespace"] == "team"


@pytest.mark.asyncio
@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
async def test_create_with_a_taken_id_leaves_the_existing_row_alone(store, monkeypatch, bulk):
    memory_id = await _add(store, {"kept": "yes"})
    before = await _row(store, memory_id)
    monkeypatch.setattr(memories, "new_memory_id", lambda: memory_id)
    request = MemoryCreateRequest(content="a different memory", category="facts", tags=["planted"])
    if bulk:

        async def no_vectors(texts):
            return []

        async def no_events(*_args, **_kwargs):
            return None

        monkeypatch.setattr(memories, "_get_embeddings_batch", no_vectors)
        monkeypatch.setattr(memories, "_publish_bulk_created_events", no_events)
        result = await memories.bulk_create_memories(BulkCreateRequest(memories=[request]), user=_alice())
        assert result.created == 0 and len(result.errors) == 1
    else:
        with pytest.raises((HTTPException, DuplicateMemoryError)) as conflict:
            await memories.create_memory(request, Response(), user=_alice())
        assert getattr(conflict.value, "status_code", 409) == 409
    assert await _row(store, memory_id) == before
    async with store.transactional() as tx:
        tags = await store.memories.fetch_memory_tags(tx, [memory_id])
    assert "planted" not in str(tags)
