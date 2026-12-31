"""Import, export and deletion behavior on each live backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.domain.portability import export as export_module
from mnemos.domain.portability import snapshots as snap
from mnemos.domain.portability.export import export_memories
from mnemos.domain.portability.import_ import import_memories
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
ALICE = UserContext(user_id="alice", group_ids=[], role="user", namespace="work", authenticated=True)
BOB = UserContext(user_id="bob", group_ids=[], role="user", namespace="work", authenticated=True)
ROOT_USER = UserContext(user_id="root", group_ids=[], role="root", namespace="work", authenticated=True)

TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3
# Short enough for the narrowest text column a compressed variant has.
SHORT_TOKEN = "sk-" + "A1b2C3d4E5f6G7h8A1b2C3d4"


def _mid() -> str:
    return f"mem_{uuid.uuid4().hex[:12]}"


async def _all(store, sql: str, *params) -> list[dict]:
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return [dict(row) for row in await ops.fetchall(sql, *params)]


async def _run(store, sql: str, *params) -> int:
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return await ops.execute(sql, *params)


async def _add(store, memory_id: str, *, content: str = "plain text", namespace: str = "work", mode: int = 600) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace=namespace,
            permission_mode=mode,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            created=None,
            updated=None,
        )
    # Engines without a snapshot trigger start a memory with no history; a
    # restore needs a main-branch entry, so give every arm one.
    if not await _all(store, "SELECT id FROM memory_versions WHERE memory_id = ? AND branch = 'main'", memory_id):
        await _add_version(store, memory_id, 1, branch="main", content=content)


async def _add_triple(
    store,
    memory_id: str | None,
    subject: str = "thing",
    *,
    valid_from: datetime | None = None,
    valid_until: datetime | None = None,
) -> str:
    triple_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject=subject,
            predicate="relates_to",
            obj="other",
            subject_type=None,
            object_type=None,
            valid_from=valid_from,
            valid_until=valid_until,
            memory_id=memory_id,
            confidence=1.0,
            created=None,
            owner_id="alice",
            namespace="work",
        )
    return triple_id


async def _add_version(
    store,
    memory_id: str,
    version_num: int,
    *,
    group_id: str | None = None,
    branch: str = "side",
    content: str = "older text",
) -> str:
    version_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        status = await store.memory_versions.insert_memory_version(
            tx,
            version_id=version_id,
            memory_id=memory_id,
            version_num=version_num,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json="{}",
            verbatim_content=None,
            owner_id="alice",
            namespace="work",
            permission_mode=640,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            snapshot_at=None,
            snapshot_by="alice",
            change_type="update",
            commit_hash=uuid.uuid4().hex,
            parent_version_id=None,
            branch=branch,
            merge_parents=[],
            group_id=group_id,
        )
    assert status == "INSERT 0 1", status
    return version_id


async def _add_variant(store, memory_id: str, *, content: str = "short form", **fields) -> None:
    values = dict(
        memory_id=memory_id,
        owner_id="alice",
        winner_candidate_id=None,
        engine_id="engine-a",
        engine_version="1.0",
        compressed_content=content,
        compressed_tokens=3,
        compression_ratio=0.5,
        quality_score=0.9,
        composite_score=0.8,
        scoring_profile="balanced",
        judge_model="judge-a",
        selected_at=None,
    )
    values.update(fields)
    async with store.transactional() as tx:
        await store.compression.insert_compressed_variant(tx, **values)


def _record(record_id: str, content: str = "plain text", **payload) -> dict:
    return {
        "id": record_id,
        "kind": "memory",
        "payload_version": "mnemos-3.1",
        "payload": {"content": content, "category": "facts", **payload},
    }


def _triple(memory_id: str | None, subject: str = "thing", **extra) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "subject_literal": subject,
        "predicate": "relates_to",
        "object_literal": "other",
        "memory_id": memory_id,
        **extra,
    }


def _envelope(records: list[dict], **sidecars) -> MPFEnvelope:
    return MPFEnvelope(mpf_version="0.1.1", source_system="test", records=records, **sidecars)


async def _import(store, envelope: MPFEnvelope, *, user=BOB, preserve_owner: bool = False, **options):
    async with store.transactional() as tx:
        return await import_memories(store, tx, envelope=envelope, preserve_owner=preserve_owner, user=user, **options)


async def _export(store, *, user=ROOT_USER, include_secrets: bool = False, include_sidecars: bool = True, **options) -> MPFEnvelope:
    async with store.transactional() as tx:
        return await export_memories(
            store,
            tx,
            user=user,
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=include_sidecars,
            include_secrets=include_secrets,
            mpf_version="0.2",
            **options,
        )


# ── identity serialization ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_delete_waits_for_a_transaction_that_holds_the_identity(backend):  # noqa: F811
    arm, store = backend
    if arm == "sqlite":
        pytest.skip("SQLite admits one writer at a time; the write transaction itself serializes")
    memory_id = _mid()
    await _add(store, memory_id)

    async def _delete():
        async with store.transactional() as tx:
            return await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="alice")

    async with store.transactional() as holder:
        await store.memories.lock_memory_identities(holder, [memory_id])
        waiting = asyncio.create_task(_delete())
        await asyncio.sleep(1.0)
        # The delete has not gone through while the identity is held.
        assert not waiting.done()
        async with store.transactional() as observer:
            ops = _Ops(observer, transaction_dialect(observer))
            assert await ops.fetchall("SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL", memory_id)
    assert await asyncio.wait_for(waiting, timeout=60)
    assert await _all(store, "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL", memory_id) == []


@pytest.mark.asyncio
async def test_deletion_record_restore_waits_for_a_holder_of_the_identity(backend):  # noqa: F811
    arm, store = backend
    if arm == "sqlite":
        pytest.skip("SQLite admits one writer at a time; the write transaction itself serializes")
    memory_id = _mid()
    entry = {
        "id": str(uuid.uuid4()),
        "record_id": memory_id,
        "deleted_at": "2026-03-04T05:06:07+00:00",
        "deleted_by": "alice",
        "reason": "requested",
        "metadata": {
            "_mnemos_request_kind": "gdpr_wipe",
            "_mnemos_requested_at": "2026-03-04T05:00:00+00:00",
            "_mnemos_source": ["rest"],
            "_mnemos_owner_id": "alice",
            "_mnemos_namespace": "work",
        },
    }
    envelope = MPFEnvelope(mpf_version="0.2.0", source_system="test", records=[], deletion_log=[entry])

    async def _restore():
        return await _import(store, envelope, user=ROOT_USER, preserve_owner=True)

    async with store.transactional() as holder:
        await store.memories.lock_memory_identities(holder, [memory_id])
        waiting = asyncio.create_task(_restore())
        await asyncio.sleep(1.0)
        assert not waiting.done()
    await asyncio.wait_for(waiting, timeout=60)
    assert len(await _all(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", memory_id)) == 1


# ── PostgreSQL delete audit ──────────────────────────────────────────────────


async def _blocked_delete(store, memory_id: str, visibility, interfere: str, *params):
    """Run ``interfere`` uncommitted, start a delete that must wait on the row, commit, return the delete's result."""

    async def _delete():
        async with store.transactional() as tx:
            return await store.memories.delete_memory(tx, memory_id, visibility=visibility, requested_by="alice")

    async with store.transactional() as first:
        ops = _Ops(first, transaction_dialect(first))
        assert await ops.execute(interfere, *params) == 1
        waiting = asyncio.create_task(_delete())
        await asyncio.sleep(1.0)
        assert not waiting.done()
    return await asyncio.wait_for(waiting, timeout=60)


@pytest.mark.asyncio
async def test_postgres_delete_that_removes_nothing_writes_no_audit_row(backend):  # noqa: F811
    arm, store = backend
    if arm != "postgres":
        pytest.skip("the hard-delete statement under test is PostgreSQL's")
    memory_id = _mid()
    await _add(store, memory_id)
    result = await _blocked_delete(store, memory_id, ROOT, "DELETE FROM memories WHERE id = ?", memory_id)
    assert result is None
    assert await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", memory_id) == []


@pytest.mark.asyncio
async def test_postgres_delete_rechecks_visibility_on_the_row_it_removes(backend):  # noqa: F811
    arm, store = backend
    if arm != "postgres":
        pytest.skip("the hard-delete statement under test is PostgreSQL's")
    memory_id = _mid()
    await _add(store, memory_id)
    owner_only = VisibilityFilter(VisibilityScope.OWN_ONLY, "alice", (), "work")
    result = await _blocked_delete(
        store, memory_id, owner_only, "UPDATE memories SET owner_id = ? WHERE id = ?", "mallory", memory_id
    )
    assert result is None
    assert [row["owner_id"] for row in await _all(store, "SELECT owner_id FROM memories WHERE id = ?", memory_id)] == [
        "mallory"
    ]
    assert await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", memory_id) == []


@pytest.mark.asyncio
async def test_two_deletes_of_one_memory_leave_one_audit_row(backend):  # noqa: F811
    arm, store = backend
    if arm == "sqlite":
        pytest.skip("SQLite admits one writer at a time")
    memory_id = _mid()
    await _add(store, memory_id)

    async def _delete():
        async with store.transactional() as tx:
            return await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="alice")

    # A loser either finds nothing to delete or, where the engine reports a
    # row that changed under its read view, is told to retry. Neither may
    # leave an audit row behind.
    results = await asyncio.gather(*[_delete() for _ in range(4)], return_exceptions=True)
    assert sum(1 for result in results if result and not isinstance(result, BaseException)) == 1
    assert await _all(store, "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL", memory_id) == []
    assert len(await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", memory_id)) == 1


# ── compression metadata and contents ────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["engine_id", "engine_version", "scoring_profile", "judge_model"])
async def test_default_exports_redact_compression_text_fields(backend, tmp_path, field):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    try:
        await _add_variant(store, memory_id, **{field: SHORT_TOKEN})
    except Exception as exc:  # noqa: BLE001 - a column constraint, whatever the driver calls it
        pytest.skip(f"this backend does not store free text in {field}: {type(exc).__name__}")

    envelope = await _export(store)
    assert SHORT_TOKEN not in envelope.model_dump_json()
    assert len(envelope.compression_manifest or []) == 1

    opened = await snap.open_export_snapshot(store, user=ROOT_USER, include_sidecars=True, mpf_version="0.3")
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ROOT_USER)
    assert SHORT_TOKEN not in json.dumps(page, default=str)
    assert len(page["compression_manifest"] or []) == 1

    await charon.export_bundle_from_backend(store, tmp_path / "bundle")
    bundle_text = "".join(
        path.read_text(encoding="utf-8", errors="replace")
        for path in (tmp_path / "bundle").rglob("*")
        if path.is_file()
    )
    assert SHORT_TOKEN not in bundle_text
    # The variant still travels. A default bundle is shareable, so it names
    # the memory by its concept id, not by the row id.
    variants = (
        (tmp_path / "bundle" / charon.SIDECAR_DIR / charon.COMPRESSION_SIDECAR).read_text(encoding="utf-8").splitlines()
    )
    assert len(variants) == 1
    assert mif.concept_urn(memory_id) in bundle_text

    # An export that asks for secrets still carries the stored value.
    assert SHORT_TOKEN in (await _export(store, include_secrets=True)).model_dump_json()


def _manifest_entry(record_id: str, content: str) -> dict:
    return {
        "record_id": record_id,
        "engine_id": "engine-a",
        "engine_version": "1.0",
        "compressed_content": content,
        "compressed_tokens": 3,
        "compression_ratio": 0.5,
        "quality_score": 0.9,
        "composite_score": 0.8,
        "scoring_profile": "balanced",
        "owner_id": "alice",
    }


@pytest.mark.asyncio
async def test_ordinary_mpf_import_does_not_store_a_secret_in_a_variant(backend):  # noqa: F811
    _arm, store = backend
    source_id = _mid()
    envelope = _envelope([_record(source_id)], compression_manifest=[_manifest_entry(source_id, f"key {TOKEN}")])
    stats = await _import(store, envelope)
    assert stats.imported == 1
    stored = await _all(store, "SELECT compressed_content FROM memory_compressed_variants")
    assert len(stored) == 1
    assert TOKEN not in str(stored[0]["compressed_content"])


@pytest.mark.asyncio
async def test_trusted_mpf_restore_keeps_variant_contents(backend):  # noqa: F811
    _arm, store = backend
    source_id = _mid()
    content = f"key {TOKEN}"
    record = _record(source_id, owner_id="alice", namespace="work")
    envelope = _envelope([record], compression_manifest=[_manifest_entry(source_id, content)])
    stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported.get("compression_manifest") == 1
    stored = await _all(
        store, "SELECT compressed_content FROM memory_compressed_variants WHERE memory_id = ?", source_id
    )
    assert [str(row["compressed_content"]) for row in stored] == [content]


@pytest.mark.asyncio
async def test_bundle_import_variant_contents_follow_the_restore_mode(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    content = f"key {TOKEN}"
    await _add(store, memory_id)
    await _add_variant(store, memory_id, content=content)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)

    async def _wipe():
        await _run(store, "DELETE FROM memory_compressed_variants")
        await _run(store, "DELETE FROM memories")
        # After the memory: its removal may itself write a history row.
        await _run(store, "DELETE FROM memory_versions")

    await _wipe()
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    stored = await _all(
        store, "SELECT compressed_content FROM memory_compressed_variants WHERE memory_id = ?", memory_id
    )
    assert [str(row["compressed_content"]) for row in stored] == [content]

    await _wipe()
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", owner_id="bob", namespace="team")
    stored = await _all(store, "SELECT compressed_content FROM memory_compressed_variants")
    assert len(stored) == 1
    assert TOKEN not in str(stored[0]["compressed_content"])


# ── resumable snapshots ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_snapshot_page_drops_dependent_rows_deleted_after_open(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    kept_triple = await _add_triple(store, memory_id, "kept")
    gone_triple = await _add_triple(store, memory_id, "gone")
    kept_free = await _add_triple(store, None, "free-kept")
    gone_free = await _add_triple(store, None, "free-gone")
    moved_triple = await _add_triple(store, memory_id, "moved")
    kept_version = await _add_version(store, memory_id, 41)
    gone_version = await _add_version(store, memory_id, 42)
    other_id = _mid()
    await _add(store, other_id)

    opened = await snap.open_export_snapshot(
        store, user=ALICE, include_sidecars=True, include_unattached_kg=True, mpf_version="0.3"
    )
    before = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    assert {entry["id"] for entry in before["kg_triples"]} == {
        kept_triple,
        gone_triple,
        kept_free,
        gone_free,
        moved_triple,
    }
    assert {kept_version, gone_version} <= {str(entry["id"]) for entry in before["memory_versions"]}

    stamp = "2026-01-01 00:00:00" if arm == "sqlite" else datetime(2026, 1, 1)
    version_key = "CAST(id AS TEXT)" if arm == "postgres" else "id"
    assert (
        await _run(store, "UPDATE kg_triples SET deleted_at = ? WHERE id IN (?, ?)", stamp, gone_triple, gone_free) == 2
    )
    assert (
        await _run(store, f"UPDATE memory_versions SET deleted_at = ? WHERE {version_key} = ?", stamp, gone_version)
        == 1
    )
    assert await _run(store, "UPDATE kg_triples SET memory_id = ? WHERE id = ?", other_id, moved_triple) == 1

    after = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    assert {entry["id"] for entry in after["kg_triples"]} == {kept_triple, kept_free}
    versions = {str(entry["id"]) for entry in after["memory_versions"]}
    assert kept_version in versions and gone_version not in versions
    assert {record["id"] for record in after["records"]} == {memory_id, other_id}


@pytest.mark.asyncio
async def test_snapshot_page_checks_scope_on_the_row_it_serves(backend, monkeypatch):  # noqa: F811
    """The served row is checked itself, whatever the eligibility read said about it."""
    _arm, store = backend
    kept, moved = _mid(), _mid()
    await _add(store, kept)
    await _add(store, moved)
    opened = await snap.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")

    real = snap._currently_eligible_ids

    async def stale(backend_, tx, memory_ids, scope):
        return await real(backend_, tx, memory_ids, scope) | {moved}

    assert await _run(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "mallory", moved) == 1
    monkeypatch.setattr(snap, "_currently_eligible_ids", stale)
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    assert {record["id"] for record in page["records"]} == {kept}


# ── dependent-row authorization ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_trusted_sidecar_only_import_does_not_attach_to_a_deleted_memory(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    stamp = "2026-01-01 00:00:00" if _arm == "sqlite" else datetime(2026, 1, 1)
    assert await _run(store, "UPDATE memories SET deleted_at = ? WHERE id = ?", stamp, memory_id) == 1

    triple = _triple(memory_id, "late", owner_id="alice", namespace="work")
    stats = await _import(store, _envelope([], kg_triples=[triple]), user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported == {}
    assert await _all(store, "SELECT id FROM kg_triples") == []


@pytest.mark.asyncio
async def test_trusted_sidecar_only_import_honors_the_deletion_log_for_the_parent(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    async with store.transactional() as tx:
        assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="alice")

    triple = _triple(memory_id, "late", owner_id="alice", namespace="work")
    stats = await _import(store, _envelope([], kg_triples=[triple]), user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported == {}
    assert await _all(store, "SELECT id FROM kg_triples WHERE deleted_at IS NULL") == []


@pytest.mark.asyncio
async def test_ordinary_mpf_import_leaves_out_unattached_graph_rows(backend):  # noqa: F811
    _arm, store = backend
    stats = await _import(store, _envelope([], kg_triples=[_triple(None, "free")]))
    assert stats.kg_triples_unattached_skipped == 1
    assert stats.sidecars_imported == {}
    assert await _all(store, "SELECT id FROM kg_triples") == []

    asked = await _import(store, _envelope([], kg_triples=[_triple(None, "free")]), import_unattached_kg=True)
    assert asked.kg_triples_unattached_skipped == 0
    assert asked.sidecars_imported == {"kg_triples": 1}

    restored = await _import(
        store,
        _envelope([], kg_triples=[_triple(None, "restored", owner_id="alice", namespace="work")]),
        user=ROOT_USER,
        preserve_owner=True,
    )
    assert restored.sidecars_imported == {"kg_triples": 1}


# ── vault-labelled records ───────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("marking", [{"namespace": "vault"}, {"metadata": {"secret_vaulted": True}}])
async def test_ordinary_mpf_import_leaves_out_vault_labelled_records(backend, marking):  # noqa: F811
    _arm, store = backend
    private_id, plain_id = _mid(), _mid()
    envelope = _envelope(
        [_record(private_id, "kept private", **marking), _record(plain_id)],
        kg_triples=[_triple(private_id, "private-link"), _triple(plain_id, "plain-link")],
    )
    stats = await _import(store, envelope)
    assert (stats.imported, stats.vault_skipped) == (1, 1)
    assert stats.sidecars_vault_skipped == {"kg_triples": 1}
    assert [row["content"] for row in await _all(store, "SELECT content FROM memories")] == ["plain text"]
    assert [row["subject"] for row in await _all(store, "SELECT subject FROM kg_triples")] == ["plain-link"]


@pytest.mark.asyncio
async def test_trusted_mpf_restore_keeps_vault_labelled_records(backend):  # noqa: F811
    _arm, store = backend
    private_id = _mid()
    record = _record(private_id, "kept private", owner_id="alice", namespace="vault")
    stats = await _import(store, _envelope([record]), user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.vault_skipped) == (1, 0)
    assert await _all(store, "SELECT namespace, content FROM memories WHERE id = ?", private_id) == [
        {"namespace": "vault", "content": "kept private"}
    ]


# ── group ownership ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_version_rows_store_their_group(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = ? WHERE id = ?", "team-now", memory_id)
    explicit = await _add_version(store, memory_id, 41, group_id="team-then")
    inherited = await _add_version(store, memory_id, 42)
    async with store.transactional() as tx:
        groups = await store.memory_versions.fetch_memory_version_groups(tx, [explicit, inherited])
    assert groups == {explicit: "team-then", inherited: "team-now"}


@pytest.mark.asyncio
async def test_trusted_mpf_restore_keeps_live_and_historical_groups(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = ? WHERE id = ?", "team-now", memory_id)
    grouped = await _add_version(store, memory_id, 41, group_id="team-then")
    ungrouped = await _add_version(store, memory_id, 42)
    async with store.transactional() as tx:
        await store.memory_versions.restore_memory_version_group(tx, version_id=ungrouped, group_id=None)

    envelope = await _export(store, include_secrets=True)
    dumped = json.loads(envelope.model_dump_json(exclude_none=True))
    assert [record["payload"]["group_id"] for record in dumped["records"]] == ["team-now"]

    await _run(store, "DELETE FROM memories WHERE id = ?", memory_id)
    # After the memory: its removal may itself write a history row.
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
    restore = MPFEnvelope.model_validate(dumped)
    stats = await _import(store, restore, user=ROOT_USER, preserve_owner=True)
    assert stats.imported == 1 and stats.failed == 0

    assert await _all(store, "SELECT group_id, permission_mode FROM memories WHERE id = ?", memory_id) == [
        {"group_id": "team-now", "permission_mode": 640}
    ]
    async with store.transactional() as tx:
        groups = await store.memory_versions.fetch_memory_version_groups(tx, [grouped, ungrouped])
    assert groups == {grouped: "team-then", ungrouped: None}

    # The same restore again matches what is stored.
    again = await _import(store, MPFEnvelope.model_validate(dumped), user=ROOT_USER, preserve_owner=True)
    assert (again.imported, again.failed) == (0, 0)
    assert again.sidecars_failed == {}

    # A file that states a different group for a stored row does not match it.
    for record in dumped["records"]:
        record["payload"]["group_id"] = "team-other"
    differing = await _import(store, MPFEnvelope.model_validate(dumped), user=ROOT_USER, preserve_owner=True)
    assert differing.imported == 0 and differing.failed == 1
    assert [row["group_id"] for row in await _all(store, "SELECT group_id FROM memories WHERE id = ?", memory_id)] == [
        "team-now"
    ]


@pytest.mark.asyncio
async def test_version_group_mismatch_is_not_an_idempotent_repeat(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _add_version(store, memory_id, 41, group_id="team-then")
    dumped = json.loads((await _export(store, include_secrets=True)).model_dump_json(exclude_none=True))
    await _run(store, "DELETE FROM memories WHERE id = ?", memory_id)
    # After the memory: its removal may itself write a history row.
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
    first = await _import(store, MPFEnvelope.model_validate(dumped), user=ROOT_USER, preserve_owner=True)
    assert first.imported == 1 and first.sidecars_failed == {}, first.errors

    changed = 0
    for entry in dumped["memory_versions"]:
        if entry.get("group_id") == "team-then":
            entry["group_id"] = "team-other"
            changed += 1
    assert changed == 1
    stats = await _import(store, MPFEnvelope.model_validate(dumped), user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_failed.get("memory_versions") == 1, stats.errors


@pytest.mark.asyncio
async def test_ordinary_mpf_import_ignores_group_ownership(backend):  # noqa: F811
    _arm, store = backend
    stats = await _import(store, _envelope([_record(_mid(), group_id="team-now")]))
    assert stats.imported == 1
    assert [row["group_id"] for row in await _all(store, "SELECT group_id FROM memories")] == [None]


@pytest.mark.asyncio
async def test_bundle_restore_keeps_a_version_without_a_group(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = ? WHERE id = ?", "team-now", memory_id)
    grouped = await _add_version(store, memory_id, 41, group_id="team-then")
    ungrouped = await _add_version(store, memory_id, 42)
    async with store.transactional() as tx:
        await store.memory_versions.restore_memory_version_group(tx, version_id=ungrouped, group_id=None)

    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)
    await _run(store, "DELETE FROM memories WHERE id = ?", memory_id)
    # After the memory: its removal may itself write a history row.
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)

    assert [row["group_id"] for row in await _all(store, "SELECT group_id FROM memories WHERE id = ?", memory_id)] == [
        "team-now"
    ]
    async with store.transactional() as tx:
        groups = await store.memory_versions.fetch_memory_version_groups(tx, [grouped, ungrouped])
    assert groups == {grouped: "team-then", ungrouped: None}


# ── deletion-log pagination ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_deletion_log_pages_through_mixed_and_identical_timestamps(backend, monkeypatch):  # noqa: F811
    arm, store = backend
    memory_ids = [_mid() for _ in range(5)]
    for memory_id in memory_ids:
        await _add(store, memory_id)
        async with store.transactional() as tx:
            assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")
    # Three rows share one instant; on SQLite two of them carry the shape the
    # column default writes (no offset, a space separator), one the ISO shape.
    same = "2026-03-01 10:00:00" if arm == "sqlite" else datetime(2026, 3, 1, 10, 0, 0)
    for memory_id in memory_ids[:2]:
        assert await _run(store, "UPDATE deletion_log SET executed_at = ? WHERE memory_id = ?", same, memory_id) == 1
    iso = "2026-03-01T10:00:00+00:00" if arm == "sqlite" else same
    assert await _run(store, "UPDATE deletion_log SET executed_at = ? WHERE memory_id = ?", iso, memory_ids[2]) == 1

    monkeypatch.setattr(export_module, "_EXPORT_SIDECAR_HARD_LIMIT", 1)
    seen: list[str] = []
    cursor: str | None = None
    for _page in range(8):
        envelope = await _export(store, include_secrets=True, deletion_log_cursor=cursor)
        seen.extend(entry["record_id"] for entry in envelope.deletion_log or [])
        cursor = envelope.deletion_log_next_cursor
        if cursor is None:
            break
    assert cursor is None
    assert sorted(seen) == sorted(memory_ids)
