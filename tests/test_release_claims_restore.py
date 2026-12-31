"""Restore fidelity, merge and revert audit entries, row counts and container checks.

Live arms as in ``test_release_claims_cross_backend``.
"""

from __future__ import annotations

import hashlib
import io
import json
import os

import pytest

from mnemos.portability import charon, container, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_release_claims_cross_backend import (
    ROOT,
    ROOT_USER,
    _add,
    _id,
    _ops_do,
    _rows,
    signing,  # noqa: F401  (fixture)
)


# ── Namespace-scoped row counts ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_live_row_count_binds_on_postgres(backend):  # noqa: F811
    from mnemos.persistence.deletion_ops import count_live_target_rows

    arm, store = backend
    if arm != "postgres":
        pytest.skip("asyncpg statements")
    async with store._pool.acquire() as conn:
        counts = await count_live_target_rows(conn, "nobody", "work")
    assert not any(counts.values())


# ── Merge and revert under the audit chain ───────────────────────────────────


async def _audit(store, memory_id: str, op: str) -> None:
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

    async with store.transactional() as tx:
        snapshot = await fetch_audit_snapshot(tx, memory_id)
        await write_transaction_audit(tx, op=op, memory_id_str=memory_id, snapshot=snapshot, writer_id="alice")


async def _verify(store, memory_id: str) -> dict:
    from mnemos.audit.lineage import verify_memory_lineage

    trusted_secret = os.environ["MNEMOS_SESSION_SECRET"].encode("utf-8")
    assert trusted_secret
    async with store.transactional() as tx:
        return await verify_memory_lineage(
            store, tx, memory_id=memory_id, visibility=ROOT, trusted_session_secret=trusted_secret
        )


async def _two_versions(store, monkeypatch) -> str:
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", store)
    monkeypatch.setattr(lc, "_pool", getattr(store, "_pool", None))
    memory_id = _id()
    await _add(store, memory_id)
    await _audit(store, memory_id, "create")
    async with store.transactional() as tx:
        made = await store.memory_branches.create_memory_branch(tx, memory_id, "topic", None, ROOT_USER)
    assert made["success"], made
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"content": "newer text"})
    await _audit(store, memory_id, "update")
    result = await _verify(store, memory_id)
    assert result["verified"], (result["failures"], result["current_state"])
    return memory_id


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["merge", "revert"])
async def test_merge_and_revert_sign_the_row_they_leave(backend, signing, monkeypatch, route):  # noqa: F811
    from mnemos.api.routes import dag, versions

    _, store = backend
    memory_id = await _two_versions(store, monkeypatch)
    if route == "merge":
        done = await dag.merge_branch(
            memory_id, dag.MergeRequest(source_branch="topic"), target_branch="main", user=ROOT_USER
        )
        assert done.success, done
    else:
        await versions.revert_memory(memory_id, 1, branch="main", user=ROOT_USER)
    row = (await _rows(store, "SELECT content, content_hash FROM memories WHERE id = ?", memory_id))[0]
    assert row["content"] == "plain text"
    assert row["content_hash"] == hashlib.sha256(b"plain text").hexdigest()
    result = await _verify(store, memory_id)
    assert result["verified"], (result["failures"], result["current_state"])
    assert result["current_state"]["status"] == "matches_head"
    assert result["chain"]["length"] == 3


@pytest.mark.asyncio
async def test_report_version_readability_after_direct_deletion(backend):  # noqa: F811
    arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")
    try:
        async with store.transactional() as tx:
            await store.memories.assert_memory_readable(tx, memory_id, ROOT_USER)
        readable = True
    except Exception as exc:  # noqa: BLE001 - reporting probe
        readable = type(exc).__name__
    rows = await _rows(
        store, "SELECT change_type, content FROM memory_versions WHERE memory_id = ? AND deleted_at IS NULL", memory_id
    )
    print("VERSIONS", arm, readable, [(r["change_type"], str(r["content"])) for r in rows])


# ── CLI restore ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_cli_restore_without_sidecars_keeps_row_state(backend, tmp_path, monkeypatch):  # noqa: F811
    from types import SimpleNamespace

    from mnemos.domain.portability.export import export_memories
    from mnemos.domain.portability.import_ import import_memories
    from mnemos.domain.portability.schemas import MPFEnvelope
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.tools import memory_import

    arm, store = backend
    if arm != "sqlite":
        pytest.skip("client-side behaviour")
    archived, target, member = _id(), _id(), _id()
    for memory_id in (archived, target, member):
        await _add(store, memory_id)
    await _ops_do(
        store,
        "UPDATE memories SET content = ?, archived_at = ? WHERE id = ?",
        f"ARCHIVED:{archived}",
        "2026-01-02T03:04:05+00:00",
        archived,
    )
    async with store.transactional() as tx:
        await store.memories.replace_memory_tags(tx, member, ["kept"])
    await _ops_do(
        store,
        "UPDATE memories SET consolidated_into = ?, consolidated_at = ? WHERE id = ?",
        target,
        "2026-01-03T00:00:00+00:00",
        member,
    )
    async with store.transactional() as tx:
        envelope = await export_memories(
            store,
            tx,
            user=ROOT_USER,
            category=None,
            limit=100,
            offset=0,
            owner_id="alice",
            namespace="work",
            include_sidecars=False,
        )
    source = tmp_path / "export.json"
    source.write_text(json.dumps(envelope.model_dump(mode="json", exclude_none=True)))

    sent: list[dict] = []

    class Reply(io.BytesIO):
        status = 200

    def capture(request, timeout=None):
        sent.append(json.loads(request.data))
        return Reply(json.dumps({"imported": len(sent[-1]["records"])}).encode())

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", capture)
    memory_import.JsonImporter(str(source), preserve_metadata=True).run()

    other = SqliteBackend(tmp_path / "other.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await other.open()
    try:
        for body in sent:
            async with other.transactional() as tx:
                stats = await import_memories(
                    other, tx, envelope=MPFEnvelope(**body), preserve_owner=True, user=ROOT_USER
                )
            assert not stats.failed, stats.errors
        rows = {r["id"]: r for r in await _rows(other, "SELECT id, archived_at, consolidated_into FROM memories")}
        async with other.transactional() as tx:
            tags = await other.memories.fetch_memory_tags(tx, [member])
    finally:
        await other.close()
    assert rows[archived]["archived_at"] is not None
    assert rows[member]["consolidated_into"] == target
    assert list(tags.get(member) or []) == ["kept"]


# ── Split restores, line endings, containers ─────────────────────────────────


def test_unattached_graph_rows_can_be_split_across_requests():
    from mnemos.tools.memory_import import split_envelope

    triples = [{"id": f"t{n}", "subject": "s" * 200, "memory_id": None} for n in range(40)]
    envelope = {"mpf_version": "0.2.0", "records": [], "kg_triples": triples}
    requests = split_envelope(envelope, 2000)
    assert len(requests) > 1
    assert [row["id"] for r in requests for row in r.get("kg_triples", [])] == [t["id"] for t in triples]


@pytest.mark.asyncio
async def test_concept_file_with_crlf_reads_the_same(backend, tmp_path):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("file parsing")
    await _add(store, _id())
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    path = next(p for p in (tmp_path / "bundle").rglob("*.md"))
    before = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    assert mif.markdown_to_concept(path.read_text(encoding="utf-8")) == before


@pytest.mark.asyncio
async def test_unpack_refuses_a_repeated_concept_identity(backend, tmp_path):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("file packing")
    await _add(store, _id())
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    container.pack_container(tmp_path / "bundle", tmp_path / "one.json")
    data = json.loads((tmp_path / "one.json").read_text())
    data.pop("extensions", None)  # as another tool writes it: no bundle block, no rows
    first = next(r for r in data["records"] if r["kind"] == "memory")
    second = json.loads(json.dumps(first))
    second["payload"]["conceptType"] = "episodic" if first["payload"].get("conceptType") != "episodic" else "semantic"
    data["records"].append(second)
    (tmp_path / "two.json").write_text(json.dumps(data))
    with pytest.raises(ValueError, match="duplicate"):
        container.unpack_container(tmp_path / "two.json", tmp_path / "out")
