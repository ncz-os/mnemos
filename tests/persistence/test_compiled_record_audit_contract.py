"""Compiled-record and source-impact audit contract across all six facades."""

import asyncio
import json
import uuid
from datetime import datetime, timezone

import pytest

from mnemos.audit.route_helper import _audit_prev_head
from mnemos.core.pinakes_rules import normalize_concept_key
from mnemos.persistence.base import memory_id_audit_key
from mnemos.persistence.pinakes_compiled_audit import payload_digest
from mnemos.persistence.pinakes_compiler import PinakesCompiler
from mnemos.persistence.pinakes_source_impact import repair_provenance_page, source_snapshot
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_compiled_records_contract import (
    _claim,
    _NAMESPACE,
    _record_kwargs,
    _source,
    records as backend_records,
)

records = backend_records
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.parametrize("records", ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"), indirect=True),
]
_VISIBILITY = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)


@pytest.fixture
def chain_on(monkeypatch):
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setenv("MNEMOS_PINAKES_LIFECYCLE_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED", "true")
    monkeypatch.setattr("mnemos.persistence.pinakes_compiled_audit._require_session_secret", lambda: b"contract-key")


async def _latest(records, tx, identity):
    row = await records.backend.audit_chain.get_latest_audit_entry(tx, memory_id_audit_key(identity))
    if row is None:
        return None, None
    payload = await _Ops(tx, transaction_dialect(tx)).fetchone(
        "SELECT payload FROM pinakes_audit_payloads WHERE entry_id = ?", bytes(row["entry_id"]).hex()
    )
    decoded = json.loads(payload["payload"])
    assert bytes(row["payload_hash"]) == payload_digest(decoded)
    return row, decoded


async def test_create_replace_merge_delete_and_chain(records, chain_on):
    key = f"pinakes/{_NAMESPACE}/a"
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs(slug="a"))
        first, payload = await _latest(records, tx, key)
        assert first["op"] == "create"
        assert payload["revision"] == 1
        assert len(payload["source_hashes"]) == 1
        assert "body" not in payload
        await records.repo.replace_record(tx, **_record_kwargs(slug="a", expected_revision=1, content_hash="r" * 64))
        second, payload = await _latest(records, tx, key)
        assert bytes(second["prev_entry_id"]) == bytes(first["entry_id"])
        assert bytes(second["prev_entry_hash"]) == _audit_prev_head(first)[1]
        assert payload["prior_content_hash"] == "h" * 64
        assert payload["revision"] == 2
        await records.repo.replace_record(
            tx, **_record_kwargs(slug="b", claims=[_claim(1)], sources=[_source(_claim(1)["source_memory_ids"][0])])
        )
    compiler = PinakesCompiler(records.backend, None)
    await compiler.merge_concept(namespace=_NAMESPACE, concept_key=normalize_concept_key("Onboarding guide"))
    async with records.transaction() as tx:
        assert await records.repo.get_record(tx, namespace=_NAMESPACE, slug="b") is None
        merged, payload = await _latest(records, tx, key)
        assert payload["reason"] == "merge"
        assert payload["merged_from"] == ["a", "b"]
        assert len(payload["source_ids"]) == 2
        assert await records.repo.delete_record(tx, namespace=_NAMESPACE, slug="a") == 1
        deleted, payload = await _latest(records, tx, key)
        assert deleted["op"] == "delete"
        assert bytes(deleted["prev_entry_id"]) == bytes(merged["entry_id"])
        assert payload["prior_revision"] == 3
        assert "revision" not in payload


async def test_required_rollback_and_optional_sql_failure(records, chain_on, monkeypatch):
    async def fail(tx, repo, **kwargs):
        await _Ops(tx, transaction_dialect(tx)).execute("INSERT INTO pinakes_contract_missing_table VALUES (1)")

    monkeypatch.setattr("mnemos.persistence.pinakes_compiled_audit._append", fail)
    with pytest.raises(Exception, match="(?i)pinakes_contract_missing_table|00942|42704"):
        async with records.transaction() as tx:
            await records.repo.replace_record(tx, **_record_kwargs(slug="rollback"))
    async with records.transaction() as tx:
        assert await records.repo.get_record(tx, namespace=_NAMESPACE, slug="rollback") is None
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs(slug="rollback"))
    async with records.transaction() as tx:
        assert await records.repo.get_record(tx, namespace=_NAMESPACE, slug="rollback") is not None
        assert await _latest(records, tx, f"pinakes/{_NAMESPACE}/rollback") == (None, None)


async def _seed(records, tx, memory_id):
    now = datetime.now(timezone.utc)
    await records.backend.memories.insert_memory(
        tx,
        memory_id=memory_id,
        content="raw evidence",
        category="notes",
        subcategory=None,
        metadata_json='{"version":1,"vault_state":"open"}',
        quality_rating=5,
        owner_id="audit-contract",
        namespace=_NAMESPACE,
        permission_mode=700,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=now,
        updated=now,
    )
    version, content_hash, permission, vault = source_snapshot(
        await records.backend.memories.fetch_memory_by_id(tx, memory_id)
    )
    return _source(
        memory_id, source_version=version, content_hash=content_hash, permission=permission, vault_state=vault
    )


@pytest.mark.parametrize(
    "fields,delete,expected",
    [
        ({"content": "changed"}, None, True),
        ({"metadata": '{"version":2,"vault_state":"open"}'}, None, True),
        ({"permission_mode": 744}, None, True),
        ({"metadata": '{"version":1,"vault_state":"sealed"}'}, None, True),
        ({"content": "raw evidence"}, None, False),
        (None, "soft_delete_memory", True),
        (None, "delete_memory", True),
    ],
    ids=["hash", "version", "permission", "vault", "noop", "soft-delete", "delete"],
)
async def test_source_mutation_and_repeated_marker(records, chain_on, fields, delete, expected):
    memory_id = str(uuid.uuid4())
    memories = records.backend.memories
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="source", claims=[], sources=[source]))
        if delete:
            await getattr(memories, delete)(tx, memory_id, visibility=_VISIBILITY)
        else:
            await memories.update_memory(tx, memory_id, visibility=_VISIBILITY, fields=fields)
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="source")
        first_stamp = row["stale_at"]
        assert (first_stamp is not None) is expected
        assert len(await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug="source")) == 1
        entry, payload = await _latest(records, tx, f"pinakes/source/{memory_id}")
        assert (entry is not None) is expected
        if expected:
            assert payload["prior_version"] == 1
            assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[memory_id]) == 0
            row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="source")
            assert row["stale_at"] == first_stamp
            latest, _ = await _latest(records, tx, f"pinakes/source/{memory_id}")
            assert latest["entry_id"] == entry["entry_id"]
        await memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)


async def test_repair_pages_and_default_switch(records, chain_on, monkeypatch):
    memory_id = str(uuid.uuid4())
    memories = records.backend.memories
    monkeypatch.delenv("MNEMOS_PINAKES_LIFECYCLE_ENABLED")
    async with records.transaction() as tx:
        current = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="repair-a", claims=[], sources=[current]))
        await records.repo.replace_record(
            tx, **_record_kwargs(slug="repair-b", claims=[], sources=[{**current, "source_version": 0}])
        )
        await records.repo.replace_record(
            tx, **_record_kwargs(slug="repair-c", claims=[], sources=[_source("missing")])
        )
        assert await _latest(records, tx, f"pinakes/{_NAMESPACE}/repair-a") == (None, None)
        assert await repair_provenance_page(tx, records.repo, memories, namespace=_NAMESPACE) == (None, 0)
        monkeypatch.setenv("MNEMOS_PINAKES_LIFECYCLE_ENABLED", "true")
        monkeypatch.setenv("MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED", "false")
        cursor, count = await repair_provenance_page(tx, records.repo, memories, namespace=_NAMESPACE, limit=2)
        assert (cursor, count) == ("repair-b", 1)
        assert await repair_provenance_page(
            tx, records.repo, memories, namespace=_NAMESPACE, after_slug=cursor, limit=2
        ) == (None, 1)
        assert (await records.repo.get_record(tx, namespace=_NAMESPACE, slug="repair-a"))["stale_at"] is None
        assert await _latest(records, tx, f"pinakes/source/{memory_id}") == (None, None)
        await memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)


async def test_source_audit_failure_rolls_back_mutation_and_marker(records, chain_on, monkeypatch):
    memory_id = str(uuid.uuid4())
    memories = records.backend.memories
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="rollback-source", claims=[], sources=[source]))

    def refuse():
        raise RuntimeError("test signing failure")

    with monkeypatch.context() as failure:
        failure.setattr("mnemos.persistence.pinakes_compiled_audit._require_session_secret", refuse)
        with pytest.raises(RuntimeError, match="test signing failure"):
            async with records.transaction() as tx:
                await memories.update_memory(tx, memory_id, visibility=_VISIBILITY, fields={"content": "rejected"})
    async with records.transaction() as tx:
        assert (await memories.fetch_memory_by_id(tx, memory_id))["content"] == "raw evidence"
        assert (await records.repo.get_record(tx, namespace=_NAMESPACE, slug="rollback-source"))["stale_at"] is None
        assert await _latest(records, tx, f"pinakes/source/{memory_id}") == (None, None)
        await memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)


async def test_hard_purge_marks_sources_that_bypassed_soft_delete(records, chain_on, monkeypatch):
    from mnemos.persistence.worker_lifecycle import hard_delete_target

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    memory_id = str(uuid.uuid4())
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="purge-source", claims=[], sources=[source]))
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("UPDATE memories SET deleted_at = ? WHERE id = ?", datetime.now(timezone.utc), memory_id)
        request = {"id": str(uuid.uuid4()), "target_user_id": "audit-contract", "target_namespace": _NAMESPACE}
        await hard_delete_target(tx, request, records=records.repo)
        assert await ops.fetchone("SELECT id FROM memories WHERE id = ?", memory_id) is None
        assert (await records.repo.get_record(tx, namespace=_NAMESPACE, slug="purge-source"))["stale_at"] is not None
        assert len(await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug="purge-source")) == 1


async def test_batched_stale_marking_reaches_every_source_chain(records, chain_on):
    ids = [str(uuid.uuid4()), str(uuid.uuid4())]
    async with records.transaction() as tx:
        for index, memory_id in enumerate(ids):
            source = await _seed(records, tx, memory_id)
            await records.repo.replace_record(tx, **_record_kwargs(slug=f"batch-{index}", claims=[], sources=[source]))
        assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=ids) == 2
        for memory_id in ids:
            entry, payload = await _latest(records, tx, f"pinakes/source/{memory_id}")
            assert entry is not None, memory_id
            assert payload["source_count"] == 2
            assert payload["affected_count"] == 2
            assert len(payload["affected_records"]) == 2


async def _chain_entries(records, tx, identity):
    """Every audit-chain payload for ``identity``, oldest first."""
    ops = _Ops(tx, transaction_dialect(tx))
    rows = await ops.fetchall(
        "SELECT entry_id FROM memory_audit_chain WHERE memory_id = ? ORDER BY signed_at, entry_id",
        memory_id_audit_key(identity),
    )
    out = []
    for row in rows:
        payload_row = await ops.fetchone(
            "SELECT payload FROM pinakes_audit_payloads WHERE entry_id = ?", bytes(row["entry_id"]).hex()
        )
        payload = json.loads(payload_row["payload"])
        out.append(payload)
    return out


async def test_repeated_stale_marking_appends_no_event(records, chain_on):
    """Marking is idempotent: a record that is already stale does not gain a
    second ``pinakes.source.stale`` event when its source changes again."""
    memory_id = str(uuid.uuid4())
    memories = records.backend.memories
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="idem", claims=[], sources=[source]))
        assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[memory_id]) == 1
        identity = f"pinakes/source/{memory_id}"
        first = await _chain_entries(records, tx, identity)
        assert len(first) == 1
        # A second, unrelated source change on the already-stale record must
        # not append a repeat event.
        await memories.update_memory(tx, memory_id, visibility=_VISIBILITY, fields={"content": "changed again"})
        after = await _chain_entries(records, tx, identity)
        assert [payload["event"] for payload in after] == [payload["event"] for payload in first]
        assert after == first
        await memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)


async def test_affected_records_exclude_already_stale_records(records, chain_on):
    """A record that was stale before this marking is not an affected record."""
    memory_id = str(uuid.uuid4())
    memories = records.backend.memories
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        await records.repo.replace_record(tx, **_record_kwargs(slug="fresh", claims=[], sources=[source]))
        await records.repo.replace_record(tx, **_record_kwargs(slug="stale", claims=[], sources=[source]))
        # Stamp only the second record, then mark the whole source: the first
        # record is the only newly-stale one.
        await records.repo.mark_records_stale_for_sources(
            tx, source_memory_ids=[memory_id], record_key=(_NAMESPACE, "stale")
        )
        assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[memory_id]) == 1
        latest, payload = await _latest(records, tx, f"pinakes/source/{memory_id}")
        assert payload["affected_count"] == 1
        assert payload["affected_records"] == [[_NAMESPACE, "fresh"]]
        await memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)


async def test_batched_audit_pages_every_id(records, chain_on, monkeypatch):
    """A batch wider than the payload bound is split across events so no id
    is silently truncated, and the counts report the real totals."""
    import mnemos.persistence.pinakes_compiled_audit as audit_mod

    monkeypatch.setattr(audit_mod, "_SOURCE_ID_LIST_LIMIT", 2)
    ids = [str(uuid.uuid4()) for _ in range(3)]
    async with records.transaction() as tx:
        for index, memory_id in enumerate(ids):
            source = await _seed(records, tx, memory_id)
            await records.repo.replace_record(tx, **_record_kwargs(slug=f"page-{index}", claims=[], sources=[source]))
        assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=ids) == 3
        collected: set[str] = set()
        for memory_id in ids:
            entries = await _chain_entries(records, tx, f"pinakes/source/{memory_id}")
            assert entries, memory_id
            for payload in entries:
                assert payload["source_count"] == 3
                assert payload["affected_count"] == 3
                assert len(payload["source_ids"]) <= 2
                collected.update(payload["source_ids"])
        assert collected == set(ids)


async def test_concurrent_markings_extend_one_source_chain(records, chain_on):
    """Two transactions stamping different records of one source must not both
    extend the same chain head."""
    memory_id = str(uuid.uuid4())
    identity = f"pinakes/source/{memory_id}"
    async with records.transaction() as tx:
        source = await _seed(records, tx, memory_id)
        for slug in ("left", "right"):
            await records.repo.replace_record(tx, **_record_kwargs(slug=slug, claims=[], sources=[source]))

    first_appended = asyncio.Event()

    async def mark(slug, *, hold):
        async with records.transaction() as tx:
            if not hold:
                await first_appended.wait()
            await records.repo.mark_records_stale_for_sources(
                tx, source_memory_ids=[memory_id], record_key=(_NAMESPACE, slug)
            )
            if hold:
                # Stay open so the second writer overlaps this transaction.
                first_appended.set()
                await asyncio.sleep(1.0)

    await asyncio.gather(mark("left", hold=True), mark("right", hold=False))

    async with records.transaction() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT entry_id, prev_entry_id FROM memory_audit_chain WHERE memory_id = ?",
            memory_id_audit_key(identity),
        )
        links = [bytes(row["prev_entry_id"]) if row["prev_entry_id"] else None for row in rows]
        assert len(rows) == 2
        assert len(set(links)) == 2, "two entries extend the same head"
        await records.backend.memories.delete_memory(tx, memory_id, visibility=_VISIBILITY)
