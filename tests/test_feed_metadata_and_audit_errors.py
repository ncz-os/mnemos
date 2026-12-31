"""Metadata on outbound surfaces, and audit writes on a transaction the server ended."""

from __future__ import annotations

import base64
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mnemos.api.routes import federation, versions
from mnemos.audit import route_helper
from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.domain.federation import native_bridge
from mnemos.persistence import mysql, oracle

TOKEN = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"[:36]
METADATA = {
    "note": f"use {TOKEN}",
    "list": [{"deep": TOKEN}],
    "citations": [{"@type": "Citation", "title": TOKEN, "url": "https://example.com/a"}],
    "plain": "kept",
}


def _row(metadata) -> dict:
    return {
        "id": "mem_1",
        "content": "text",
        "category": "facts",
        "subcategory": None,
        "created": "2026-12-01T00:00:00+00:00",
        "updated": "2026-12-01T00:00:00+00:00",
        "metadata": metadata,
        "quality_rating": 75,
        "verbatim_content": "text",
        "owner_id": "alice",
        "namespace": "work",
        "permission_mode": 644,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
    }


def test_feed_and_events_mask_identical_stored_compressed_copies():
    from mnemos.persistence.nats_events import federation_memory_upsert_event

    row = _row({"secret_redact_fields": {"compressed_content": [[0, 4]]}})
    journal = {**row, "stored_compressed_content": row["content"], "compressed_content": None}
    for item in (
        native_bridge._redacted_row(journal),
        federation_memory_upsert_event({**row, "compressed_content": row["content"]}),
    ):
        assert item["content"] == item["verbatim_content"] == "[REDACTED]"
        assert "stored_compressed_content" not in item


def test_null_category_retains_the_string_contract_for_live_reads():
    from mnemos.domain.models import row_to_memory

    row = {**_row({}), "category": None}
    assert row_to_memory(row).category == ""
    assert federation._memory_item_from_row(row).category == ""
    assert json.loads(native_bridge.serialize_memory_rows([row]))[0]["category"] == ""
    assert row["category"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("threshold", [0, 1_000_000])
async def test_memory_reads_apply_parent_policy_to_derived_variants(threshold):
    from mnemos.domain.models import rows_to_memories

    row = _row({"secret_redact_fields": {"content": [[2, 13]]}})
    row.update(content="a blue meadow beyond town", compressed_content="blue meadow")
    item, = await rows_to_memories(
        [row], include_compressed=True, redact_secrets=True, thread_threshold_bytes=threshold
    )
    assert item.content == "a [REDACTED] beyond town"
    assert item.compressed_content == "[REDACTED]"


@pytest.mark.parametrize("shape", [dict, json.dumps], ids=["mapping", "text"])
def test_feed_redacts_metadata_on_both_serializers(shape):
    row = _row(shape(METADATA))
    item = federation._memory_item_from_row(row)
    wire = native_bridge.serialize_memory_rows([row])
    wire = wire.decode() if isinstance(wire, bytes) else json.dumps(wire, default=str)
    assert item.metadata["plain"] == "kept"
    assert "kept" in wire
    for text in (item.model_dump_json(), wire):
        assert TOKEN not in text


@pytest.mark.parametrize("stored", ['{"note":"' + "x" * (1024 * 1024) + '"}', "[" * 1001 + "]" * 1001],
                         ids=["size", "depth"])
def test_federation_transports_share_bounded_metadata_handling(stored):
    from mnemos.persistence.nats_events import federation_memory_upsert_event

    row = _row(stored)
    for item in (
        federation._memory_item_from_row(row).model_dump(),
        json.loads(native_bridge.serialize_memory_rows([row]))[0],
        federation_memory_upsert_event(row),
    ):
        assert item["content"] == item["verbatim_content"] == "[REDACTED]"
        assert not item["metadata"]


@pytest.mark.parametrize("stored", ["not json", "[1, 2]", "", None])
def test_feed_leaves_out_metadata_that_is_not_an_object(stored):
    assert federation._memory_item_from_row(_row(stored)).metadata is None


def test_vault_class_metadata_is_masked_where_a_row_is_read():
    deep: dict = {"note": TOKEN}
    for _ in range(12):
        deep = {"level": deep}
    classified = classify_persisted_text_fields(
        content="text", metadata={**METADATA, "tree": deep}, namespace="work", memory_id="mem_1"
    )
    assert classified.vaulted
    snapshot = {
        **_row(json.dumps(classified.metadata)),
        "memory_id": "mem_1",
        "version_num": 1,
        "snapshot_at": None,
        "change_type": "create",
        "category": None,
    }
    masked = versions._row_to_version(snapshot, redact_secrets=True)
    assert TOKEN not in masked.model_dump_json()
    assert masked.metadata["plain"] == "kept"
    assert masked.category is None
    assert versions._row_to_version(snapshot).metadata["list"] == METADATA["list"]


class _Deadlock(Exception):
    errno = 1213


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["lookup", "transaction", "rollback"])
async def test_feed_only_continues_after_a_recoverable_head_lookup(monkeypatch, failure):
    rolled_back = []

    @asynccontextmanager
    async def savepoint():
        try:
            yield
        except Exception:
            rolled_back.append(True)
            if failure != "lookup":
                raise RuntimeError("savepoint unavailable")
            raise

    @asynccontextmanager
    async def transactional():
        yield SimpleNamespace(savepoint=savepoint)

    error = _Deadlock("deadlock") if failure == "transaction" else ValueError("head unavailable")
    backend = SimpleNamespace(
        transactional=transactional,
        federation=SimpleNamespace(feed_query=AsyncMock(return_value=[_row({})])),
        audit_chain=SimpleNamespace(get_latest_audit_entries_batch=AsyncMock(side_effect=error)),
    )
    monkeypatch.setattr(federation, "require_federation_backend", lambda: backend)
    monkeypatch.setattr("mnemos.workers.audit_sealer.audit_chain_enabled", lambda: True)
    call = federation.federation_feed(
        None, None, since=None, namespace=None, category=None, limit=10, prefer_compressed=False, copy_embeddings=False
    )
    if failure == "lookup":
        assert (await call).memories[0].id == "mem_1"
    else:
        with pytest.raises(_Deadlock if failure == "transaction" else RuntimeError):
            await call
    assert rolled_back == [True]


class _Tx:
    """Records savepoint statements; the chain read fails as told."""


@pytest.mark.asyncio
@pytest.mark.parametrize("required", [False, True])
async def test_audit_error_that_ended_the_transaction_is_raised_as_it_is(monkeypatch, required):
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(b"\x42" * 32).decode())
    monkeypatch.setattr("mnemos.core.config.audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr("mnemos.core.config.audit_chain_required_flag", lambda: required)
    monkeypatch.setattr(
        "mnemos.core.config.get_settings", lambda: SimpleNamespace(server=SimpleNamespace(session_secret="s" * 32))
    )
    statements: list[str] = []

    class Ops:
        def __init__(self, tx, dialect):
            self.dialect = dialect

        async def execute(self, sql, *params):
            statements.append(sql)
            if sql.startswith(("ROLLBACK TO", "RELEASE")):
                raise RuntimeError("SAVEPOINT does not exist")

    monkeypatch.setattr("mnemos.persistence.worker_lifecycle._Ops", Ops)
    monkeypatch.setattr("mnemos.persistence.worker_lifecycle.transaction_dialect", lambda tx: "mysql")

    class Chain:
        async def get_latest_audit_entry(self, tx, memory_id):
            raise _Deadlock("deadlock found")

    with pytest.raises(_Deadlock):
        await route_helper.write_configured_audit_entry(
            SimpleNamespace(audit_chain=Chain()),
            _Tx(),
            op="create",
            memory_id_str="mem_1",
            snapshot={"content": "text", "category": "facts", "metadata": {}},
            writer_id="alice",
        )
    assert not [s for s in statements if s.startswith(("ROLLBACK", "RELEASE"))]


@pytest.mark.parametrize("module", [mysql, oracle], ids=["mysql", "oracle"])
def test_vector_text_round_trips_float32(module):
    vector = [0.00000004, 0.123456789, -1.00000012, 3.0e38, 1e-40, 0.0]
    text = module._validate_and_format_vector(vector)
    assert route_helper.normalize_embedding(text) == route_helper.normalize_embedding(vector)
    with pytest.raises(ValueError):
        module._validate_and_format_vector([1e39])
