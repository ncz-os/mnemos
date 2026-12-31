"""A replica that returns to service has its vector checked by the repository that owns vectors."""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.domain import federation


class _Vectors:
    def __init__(self) -> None:
        self.checked: list[str] = []
        self.cleared: list[str] = []
        self.models: list[tuple[str, Any]] = []

    async def clear_memory_embedding(self, tx, memory_id):
        self.cleared.append(memory_id)

    async def record_embedding_model(self, tx, memory_id, model):
        self.models.append((memory_id, model))

    async def forget_foreign_vectors(self, tx: Any, memory_ids: Any) -> list[str]:
        self.checked.extend(memory_ids)
        return []


class _Replicas:
    """The federation repository: it restores rows and has no vector methods."""

    def __init__(self) -> None:
        self.restored: list[str] = []

    async def restore_federated_memory_after_local_damage(self, tx: Any, **fields: Any) -> bool:
        self.restored.append(fields["local_id"])
        return True


@pytest.mark.asyncio
async def test_returning_row_vector_check_uses_the_memories_repository() -> None:
    vectors = _Vectors()
    await federation._forget_foreign_vectors(vectors, object(), "fed:peer:1")
    await federation._forget_foreign_vectors(None, object(), "fed:peer:2")
    assert vectors.checked == ["fed:peer:1"]


@pytest.mark.asyncio
async def test_local_repair_checks_the_vector_of_the_restored_row() -> None:
    vectors, replicas = _Vectors(), _Replicas()
    mem = {"id": "1", "content": "text", "category": "notes", "namespace": "default", "federation_sequence": 3}
    restored = await federation._repair_locally_damaged_replica(replicas, object(), "peer", "1", mem, vectors)
    assert restored is True
    local_id = f"{federation.FEDERATION_ID_PREFIX}peer:1"
    assert vectors.checked == [local_id]
    assert replicas.restored == [local_id]
    assert vectors.cleared == [local_id]
    assert vectors.models == [(local_id, None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("content", ["", "  \n\t"])
async def test_replay_without_embedding_text_keeps_vector_and_model(content, monkeypatch):
    from unittest.mock import AsyncMock

    from mnemos.audit import route_helper
    from mnemos.core import config

    monkeypatch.setattr(config, "audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr(route_helper, "fetch_audit_snapshot", AsyncMock(return_value={"content": content}))
    audit = AsyncMock()
    monkeypatch.setattr(route_helper, "write_transaction_audit", audit)
    vectors, replicas = _Vectors(), _Replicas()
    mem = {"id": "1", "content": content, "verbatim_content": "separate", "federation_sequence": 3}
    assert await federation._repair_locally_damaged_replica(replicas, object(), "peer", "1", mem, vectors)
    assert replicas.restored == ["fed:peer:1"]
    assert not vectors.checked and not vectors.cleared and not vectors.models
    assert audit.await_args.kwargs["op"] == "replicate"


@pytest.mark.asyncio
async def test_a_replay_of_a_current_row_leaves_vectors_alone() -> None:
    from unittest.mock import AsyncMock

    vectors, replicas = _Vectors(), _Replicas()
    replicas.restore_federated_memory_after_local_damage = AsyncMock(return_value=False)
    mem = {"id": "1", "content": "text", "category": "notes", "namespace": "default", "federation_sequence": 3}
    assert not await federation._repair_locally_damaged_replica(replicas, object(), "peer", "1", mem, vectors)
    assert not vectors.checked
