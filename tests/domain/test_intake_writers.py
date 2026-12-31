from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from mnemos.domain.intake.writers import IntakeWriters


@pytest.mark.asyncio
async def test_memory_writer_inserts_validated_origin_through_memory_repository():
    calls = []

    class Memories:
        async def insert_memory(self, tx, **kwargs):
            calls.append((tx, kwargs))

    checked = []

    class Fence:
        async def active_for_scope(self, tx, **scope):
            checked.append((tx, scope))

    writer = IntakeWriters(SimpleNamespace(memories=Memories(), deletion_fence=Fence()))
    origin = {
        "kind": "document",
        "ref": "notes/a.md",
        "title": "A",
        "retrieved_at": "2026-01-02T03:04:05.000000Z",
        "content_hash": "a" * 64,
    }
    await writer.write_intake_memory(
        "tx", memory_id=b"mem_intake_1", content="hello\n", namespace="docs", owner_id="owner", origin=origin
    )

    assert checked == [("tx", {"target_user_id": "owner", "target_namespace": "docs"})]
    tx, values = calls[0]
    assert tx == "tx"
    assert values["memory_id"] == "mem_intake_1"
    assert values["namespace"] == "docs"
    assert values["owner_id"] == "owner"
    assert json.loads(values["metadata_json"]) == {"origin": {**origin, "retrieved_at": "2026-01-02T03:04:05Z"}}


@pytest.mark.asyncio
async def test_audit_writer_uses_existing_chain_api(monkeypatch):
    captured = {}

    async def write_audit_entry(backend, tx, **kwargs):
        captured.update(backend=backend, tx=tx, kwargs=kwargs)

    monkeypatch.setattr("mnemos.audit.route_helper.write_audit_entry", write_audit_entry)
    monkeypatch.setattr("mnemos.core.config.audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr(
        "mnemos.core.config.get_settings", lambda: SimpleNamespace(server=SimpleNamespace(session_secret="secret"))
    )
    backend = SimpleNamespace(audit_chain=object())
    writer = IntakeWriters(backend)

    await writer.write_intake_audit("tx", op="intake_created", payload={"source_id": "s1", "memory_id": "m1"})

    assert captured["backend"] is backend
    assert captured["tx"] == "tx"
    assert captured["kwargs"]["op"] == "create"
    assert captured["kwargs"]["metadata"] == {"intake": {"op": "intake_created", "source_id": "s1", "memory_id": "m1"}}


@pytest.mark.asyncio
async def test_audit_payload_with_bytes_values_is_canonicalizable(monkeypatch):
    """The pipeline passes memory ids as bytes; the signed metadata must still canonicalize."""
    from mnemos.audit.crypto import _jcs

    captured = {}

    async def write_audit_entry(backend, tx, **kwargs):
        captured.update(kwargs)
        _jcs(kwargs["metadata"])  # the real canonicalizer, not a stand-in

    monkeypatch.setattr("mnemos.audit.route_helper.write_audit_entry", write_audit_entry)
    monkeypatch.setattr("mnemos.core.config.audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr(
        "mnemos.core.config.get_settings", lambda: SimpleNamespace(server=SimpleNamespace(session_secret="secret"))
    )
    writer = IntakeWriters(SimpleNamespace(audit_chain=object()))

    await writer.write_intake_audit(
        "tx", op="intake_created", payload={"source_id": "s1", "memory_id": b"mem_1", "nested": [b"\xff\x00"]}
    )

    assert captured["metadata"]["intake"]["memory_id"] == "mem_1"
    assert captured["metadata"]["intake"]["nested"] == ["ff00"]
