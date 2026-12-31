"""Bulk memory create webhook parity regressions."""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.api.dependencies import UserContext, get_current_user
from tests._fake_backend import install_fake_backend

pytestmark = pytest.mark.asyncio


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


@pytest.fixture
def current_user_override(monkeypatch: pytest.MonkeyPatch):
    from mnemos.api.main import app
    from mnemos.api.routes import memories

    current = {"user": _alice()}

    async def override_user():
        return current["user"]

    async def fake_embedding(_text: str) -> list[float]:
        return [0.1, 0.2, 0.3]

    async def fake_embeddings_batch(texts: list[str]) -> list[list[float]]:
        return [[0.1, 0.2, 0.3] for _text in texts]

    app.dependency_overrides[get_current_user] = override_user
    monkeypatch.setattr(memories, "_get_embedding", fake_embedding)
    monkeypatch.setattr(memories, "_get_embeddings_batch", fake_embeddings_batch)
    try:
        yield current
    finally:
        app.dependency_overrides.pop(get_current_user, None)


def _memory(content: str, category: str = "facts", subcategory: str | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"content": content, "category": category}
    if subcategory is not None:
        body["subcategory"] = subcategory
    return body


async def test_bulk_create_emits_memory_created_for_each_success(
    client,
    auth_headers: dict[str, str],
    current_user_override,
    monkeypatch: pytest.MonkeyPatch,
):
    backend = install_fake_backend(monkeypatch)

    resp = await client.post(
        "/v1/memories/bulk",
        json={
            "memories": [
                _memory("first", "facts"),
                _memory("second", "decisions", "architecture"),
                _memory("third", "notes"),
            ]
        },
        headers=auth_headers,
    )

    assert resp.status_code == 201, resp.text
    data = resp.json()
    memory_ids = data["memory_ids"]
    assert data == {"created": 3, "memory_ids": memory_ids, "errors": []}
    insert_calls = [payload for name, payload in backend.memories.calls if name == "insert_memory"]
    embedding_calls = [payload for name, payload in backend.memories.calls if name == "upsert_memory_embedding"]
    webhook_calls = [payload for name, payload in backend.webhooks.calls if name == "dispatch_event"]
    assert [call["memory_id"] for call in insert_calls] == memory_ids
    assert [call["memory_id"] for call in embedding_calls] == memory_ids
    assert {tuple(call["embedding"]) for call in embedding_calls} == {(0.1, 0.2, 0.3)}
    assert [call["payload"]["memory_id"] for call in webhook_calls] == memory_ids
    assert [call["event_type"] for call in webhook_calls] == ["memory.created"] * 3
    assert {call["owner_id"] for call in webhook_calls} == {"alice"}
    assert {call["namespace"] for call in webhook_calls} == {"alice-ns"}
    assert {call["payload"]["owner_id"] for call in webhook_calls} == {"alice"}
    assert {call["payload"]["namespace"] for call in webhook_calls} == {"alice-ns"}
    assert backend.commits == 2  # the deletion check, then the write
    assert backend.rollbacks == 0


async def test_bulk_create_uses_single_batch_embedding_call(
    client,
    auth_headers: dict[str, str],
    current_user_override,
    monkeypatch: pytest.MonkeyPatch,
):
    backend = install_fake_backend(monkeypatch)
    batch_calls: list[list[str]] = []

    async def fake_embeddings_batch(texts: list[str]) -> list[list[float]]:
        batch_calls.append(list(texts))
        return [[float(i), float(i + 1), float(i + 2)] for i, _text in enumerate(texts)]

    async def fail_single_embedding(_text: str) -> list[float]:
        raise AssertionError("bulk create must not call per-item embedding")

    from mnemos.api.routes import memories

    monkeypatch.setattr(memories, "_get_embeddings_batch", fake_embeddings_batch)
    monkeypatch.setattr(memories, "_get_embedding", fail_single_embedding)

    resp = await client.post(
        "/v1/memories/bulk",
        json={"memories": [_memory("first"), _memory("second")]},
        headers=auth_headers,
    )

    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["created"] == 2
    assert data["errors"] == []
    assert batch_calls == [["first", "second"]]
    insert_calls = [payload for name, payload in backend.memories.calls if name == "insert_memory"]
    assert [call["embedding"] for call in insert_calls] == [
        [0.0, 1.0, 2.0],
        [1.0, 2.0, 3.0],
    ]
    assert backend.commits == 2  # the deletion check, then the write
    assert backend.rollbacks == 0


async def test_bulk_create_dispatches_only_successful_items(
    client,
    auth_headers: dict[str, str],
    current_user_override,
    monkeypatch: pytest.MonkeyPatch,
):
    backend = install_fake_backend(monkeypatch)

    resp = await client.post(
        "/v1/memories/bulk",
        json={
            "memories": [
                _memory("valid one", "facts"),
                _memory("   ", "facts"),
                _memory("valid two", "notes"),
            ]
        },
        headers=auth_headers,
    )

    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["created"] == 2
    assert len(data["memory_ids"]) == 2
    assert data["errors"] == ["[1] content is empty"]
    insert_calls = [payload for name, payload in backend.memories.calls if name == "insert_memory"]
    embedding_calls = [payload for name, payload in backend.memories.calls if name == "upsert_memory_embedding"]
    webhook_calls = [payload for name, payload in backend.webhooks.calls if name == "dispatch_event"]
    assert [call["memory_id"] for call in insert_calls] == data["memory_ids"]
    assert [call["memory_id"] for call in embedding_calls] == data["memory_ids"]
    assert [call["payload"]["memory_id"] for call in webhook_calls] == data["memory_ids"]
    assert [call["payload"]["content"] for call in webhook_calls] == ["valid one", "valid two"]
    assert {call["owner_id"] for call in webhook_calls} == {"alice"}
    assert {call["namespace"] for call in webhook_calls} == {"alice-ns"}
    assert backend.commits == 2  # the deletion check, then the write
    assert backend.rollbacks == 0


async def test_bulk_create_fails_when_outbox_enqueue_fails(
    client,
    auth_headers: dict[str, str],
    current_user_override,
    monkeypatch: pytest.MonkeyPatch,
):
    backend = install_fake_backend(monkeypatch)
    backend.webhooks.configure_raise(RuntimeError("dispatcher unavailable"))

    resp = await client.post(
        "/v1/memories/bulk",
        json={"memories": [_memory("committed one"), _memory("committed two")]},
        headers=auth_headers,
    )

    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["created"] == 0
    assert data["memory_ids"] == []
    assert data["errors"] == [
        "[0] dispatcher unavailable",
        "[1] dispatcher unavailable",
    ]
    assert [name for name, _payload in backend.memories.calls if name == "insert_memory"] == [
        "insert_memory",
        "insert_memory",
    ]
    assert [name for name, _payload in backend.webhooks.calls] == [
        "dispatch_event",
        "dispatch_event",
    ]
    assert backend.commits == 2  # the deletion check, then the write
    assert backend.rollbacks == 0
