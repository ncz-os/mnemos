"""Operator restore drills for both STYX source modes, plus deletion-record restore.

Each drill produces the artifact the way STYX does, restores it into an empty
store the way the runbook says, and compares what an operator cares about:
ids, owners, namespaces, access modes, groups, vault content, graph rows,
history with its groups, compressed variants and the deletion log.

The two-store drills run on SQLite (the STYX backend source is SQLite-only).
The deletion-record tests run on SQLite always and on PostgreSQL, MySQL and
MariaDB when their DSN environment variables are set. Oracle and Db2 are not
executed by this suite.
"""

from __future__ import annotations

import asyncio
import io
import json
import urllib.parse
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse

from mnemos.core.auth_context import UserContext
from mnemos.domain.deletion_fence import deleted_memory_ids
from mnemos.domain.portability.stream import stream_export
from mnemos.domain.portability.import_ import import_memories, preflight_import_scope_fence
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon
from mnemos.tools import memory_import
from mnemos.tools.styx import source as styx_source
from mnemos.tools.styx.config import SOURCE_HTTP, StyxConfig
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_styx_source import _serve_streaming_app

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
ROOT_USER = UserContext(user_id="root", group_ids=[], role="root", namespace="default", authenticated=True)
BOB = UserContext(user_id="bob", group_ids=[], role="user", namespace="work", authenticated=True)
# Credential-shaped text inside a compressed variant: a restore that asked for
# everything has to bring it back unchanged.
VARIANT_TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3


async def _open(path) -> SqliteBackend:
    store = SqliteBackend(path, SimpleNamespace())
    await store.open()
    return store


async def _rows(store, sql: str, *params) -> list[dict]:
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return [dict(row) for row in await ops.fetchall(sql, *params)]


async def _add(store, memory_id: str, content: str, *, namespace: str = "work", mode: int = 644) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json=json.dumps({"note": "n"}),
            quality_rating=75,
            owner_id="alice",
            namespace=namespace,
            permission_mode=mode,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            embedding=None,
            created=None,
            updated=None,
        )


async def _seed(store) -> None:
    """A plain memory with a graph row, a vault memory, and a deleted memory."""
    await _add(store, "mem_plain", "plain text")
    await _add(store, "mem_vault", "kept private", namespace="vault", mode=600)
    await _add(store, "mem_gone", "removed text")
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id="kg_1",
            subject="a",
            predicate="uses",
            obj="b",
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id="mem_plain",
            confidence=None,
            created=None,
            owner_id="alice",
            namespace="work",
        )
    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, "mem_gone", visibility=ROOT, requested_by="alice")
    # Group ownership, live and historical. One snapshot names a group of its
    # own, one states it had none.
    async with store.transactional() as tx:
        assert await store.memories.update_memory(
            tx, "mem_plain", visibility=ROOT, fields={"group_id": "team-now", "permission_mode": 640}
        )
        for version_id, number, group in (("ver-grouped", 41, "team-then"), ("ver-ungrouped", 42, None)):
            status = await store.memory_versions.insert_memory_version(
                tx,
                version_id=version_id,
                memory_id="mem_plain",
                version_num=number,
                content="older text",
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
                branch="side",
                merge_parents=[],
                group_id=group,
            )
            assert status == "INSERT 0 1"
        await store.memory_versions.restore_memory_version_group(tx, version_id="ver-ungrouped", group_id=None)
        await store.compression.insert_compressed_variant(
            tx,
            memory_id="mem_plain",
            owner_id="alice",
            winner_candidate_id=None,
            engine_id="engine-a",
            engine_version="1.0",
            compressed_content=f"short form {VARIANT_TOKEN}",
            compressed_tokens=3,
            compression_ratio=0.5,
            quality_score=0.9,
            composite_score=0.8,
            scoring_profile="balanced",
            judge_model="judge-a",
            selected_at=None,
        )


async def _state(store) -> dict:
    return {
        "memories": await _rows(
            store,
            "SELECT id, content, owner_id, namespace, permission_mode, group_id FROM memories "
            "WHERE deleted_at IS NULL ORDER BY id",
        ),
        "version_groups": await _rows(
            store, "SELECT id, memory_id, group_id FROM memory_versions WHERE branch = 'side' ORDER BY id"
        ),
        "variants": await _rows(
            store,
            "SELECT memory_id, owner_id, engine_id, engine_version, compressed_content, scoring_profile, judge_model "
            "FROM memory_compressed_variants ORDER BY memory_id",
        ),
        "kg": await _rows(store, "SELECT id, memory_id, owner_id, namespace FROM kg_triples ORDER BY id"),
        "version_memories": sorted(
            {row["memory_id"] for row in await _rows(store, "SELECT memory_id FROM memory_versions")}
        ),
        "deleted": await _rows(
            store, "SELECT memory_id, owner_id, namespace, requested_by, content_hash FROM deletion_log"
        ),
    }


@pytest.mark.asyncio
async def test_backend_mode_restore_drill(tmp_path):
    source = await _open(tmp_path / "source.db")
    try:
        await _seed(source)
        before = await _state(source)
    finally:
        await source.close()

    result = await styx_source._produce_from_backend(
        SimpleNamespace(sqlite_path=tmp_path / "source.db"), tmp_path / "bundle"
    )
    assert result.vault_included is True

    target = await _open(tmp_path / "target.db")
    try:
        report = await charon.import_bundle_to_backend(
            target, tmp_path / "bundle", preserve_owner=True, redact_vault=False
        )
        after = await _state(target)
        again = await charon.import_bundle_to_backend(
            target, tmp_path / "bundle", preserve_owner=True, redact_vault=False
        )
        repeat = await _state(target)
    finally:
        await target.close()

    assert [row["id"] for row in before["memories"]] == ["mem_plain", "mem_vault"]
    assert after["memories"] == before["memories"]
    assert after["kg"] == before["kg"]
    assert after["version_memories"] == before["version_memories"]
    _assert_groups_and_variants(before, after)
    assert report["memories_inserted"] == 2
    assert "vault_memories_skipped" not in report
    # A second run of the same restore changes nothing.
    assert again["memories_inserted"] == 0
    assert repeat["memories"] == after["memories"] and repeat["kg"] == after["kg"]
    # The deleted memory's text is not in the bundle at all.
    bundle_text = "".join(
        path.read_text(encoding="utf-8", errors="replace")
        for path in (tmp_path / "bundle").rglob("*")
        if path.is_file()
    )
    assert "removed text" not in bundle_text


@pytest.mark.asyncio
async def test_backend_mode_restore_without_vault_consent_reports_the_skip(tmp_path):
    source = await _open(tmp_path / "source.db")
    try:
        await _seed(source)
    finally:
        await source.close()
    await styx_source._produce_from_backend(SimpleNamespace(sqlite_path=tmp_path / "source.db"), tmp_path / "bundle")

    target = await _open(tmp_path / "target.db")
    try:
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle", preserve_owner=True)
        after = await _state(target)
    finally:
        await target.close()
    assert [row["id"] for row in after["memories"]] == ["mem_plain"]
    assert report["vault_memories_skipped"] == 1


def _assert_groups_and_variants(before: dict, after: dict) -> None:
    assert [row["group_id"] for row in before["memories"]] == ["team-now", None]
    assert before["version_groups"] == [
        {"id": "ver-grouped", "memory_id": "mem_plain", "group_id": "team-then"},
        {"id": "ver-ungrouped", "memory_id": "mem_plain", "group_id": None},
    ]
    assert after["version_groups"] == before["version_groups"]
    assert [row["compressed_content"] for row in before["variants"]] == [f"short form {VARIANT_TOKEN}"]
    assert after["variants"] == before["variants"]


@contextmanager
def _serve_export(source_path):
    """Serve ``/v1/export`` from the store at ``source_path`` the way the service streams it."""
    app = FastAPI()

    @app.get("/v1/export")
    async def export(request: Request):
        query = request.query_params
        assert query["stream"] == "true" and query["include_secrets"] == "true"

        async def body():
            store = await _open(source_path)
            try:
                async for line in stream_export(
                    store,
                    user=ROOT_USER,
                    category=None,
                    limit=int(query["limit"]),
                    offset=int(query["offset"]),
                    owner_id=None,
                    namespace=None,
                    include_sidecars=query["include_sidecars"] == "true",
                    include_unattached_kg=False,
                    include_secrets=True,
                    mpf_version=query["mpf_version"],
                    deletion_log_from=None,
                    deletion_log_to=None,
                    deletion_log_cursor=None,
                ):
                    yield line
            finally:
                await store.close()

        return StreamingResponse(body(), media_type="application/x-ndjson")

    with _serve_streaming_app(app) as endpoint:
        yield endpoint


def _bridge(monkeypatch, target, loop, seen: list[str]):
    """Serve the importer's HTTP call from ``target`` through the import path."""

    def _urlopen(request, timeout=None):
        url = urllib.parse.urlsplit(request.full_url)
        assert url.path == "/v1/import"
        preserve = urllib.parse.parse_qs(url.query).get("preserve_owner") == ["true"]
        seen.append(url.query)
        envelope = MPFEnvelope.model_validate(json.loads(request.data))

        async def _serve():
            await preflight_import_scope_fence(target, envelope=envelope, preserve_owner=preserve, user=ROOT_USER)
            async with target.transactional() as tx:
                return await import_memories(target, tx, envelope=envelope, preserve_owner=preserve, user=ROOT_USER)

        stats = asyncio.run_coroutine_threadsafe(_serve(), loop).result(timeout=120)
        response = io.BytesIO(stats.model_dump_json().encode("utf-8"))
        response.status = 200
        response.__enter__ = lambda *a: response
        response.__exit__ = lambda *a: False
        return response

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)


@pytest.mark.asyncio
async def test_http_mode_restore_drill(tmp_path, monkeypatch):
    source = await _open(tmp_path / "source.db")
    try:
        await _seed(source)
        before = await _state(source)
    finally:
        await source.close()
    # The artifact comes from the STYX http source itself: it requests the
    # streaming export, validates the stream and materializes the envelope.
    with _serve_export(tmp_path / "source.db") as endpoint:
        config = StyxConfig(
            gdrive_folder_id="f",
            age_recipient="age1" + "q" * 58,
            source_mode=SOURCE_HTTP,
            http_endpoint=f"{endpoint}/v1/export",
            http_token="root-token",
            work_dir=tmp_path,
        )
        produced = await asyncio.to_thread(styx_source._produce_from_http, config, tmp_path / "styx")
    assert (produced.kind, produced.record_count) == ("mpf-envelope", 2)
    artifact = tmp_path / "styx" / "export.mpf.json"
    exported = json.loads(artifact.read_text(encoding="utf-8"))
    assert [entry["record_id"] for entry in exported["deletion_log"]] == ["mem_gone"]
    assert "removed text" not in artifact.read_text(encoding="utf-8")

    target = await _open(tmp_path / "target.db")
    seen: list[str] = []
    _bridge(monkeypatch, target, asyncio.get_running_loop(), seen)
    argv = ["json", "--file", str(artifact), "--preserve-metadata", "--endpoint", "http://restore.invalid"]
    try:
        assert await asyncio.to_thread(memory_import.main, argv) == 0
        after = await _state(target)
        assert await asyncio.to_thread(memory_import.main, argv) == 0
        repeat = await _state(target)
        async with target.transactional() as tx:
            still_deleted = await deleted_memory_ids(target, {"mem_gone", "mem_plain"}, tx=tx)
    finally:
        await target.close()

    assert seen == ["preserve_owner=true", "preserve_owner=true"]
    assert after["memories"] == before["memories"]
    assert after["kg"] == before["kg"]
    assert after["version_memories"] == before["version_memories"]
    _assert_groups_and_variants(before, after)
    assert [
        (row["memory_id"], row["owner_id"], row["namespace"], row["requested_by"], row["content_hash"])
        for row in after["deleted"]
    ] == [("mem_gone", "alice", "work", "alice", "not-recorded")]
    assert repeat == after
    assert still_deleted == {"mem_gone"}


def _deletion_entry(record_id: str, **metadata) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "record_id": record_id,
        "deleted_at": "2026-03-04T05:06:07+00:00",
        "deleted_by": "alice",
        "reason": "requested",
        "metadata": {
            "_mnemos_request_kind": "gdpr_wipe",
            "_mnemos_requested_at": "2026-03-04T05:00:00+00:00",
            "_mnemos_source": ["rest"],
            "_mnemos_owner_id": "alice",
            "_mnemos_namespace": "work",
            **metadata,
        },
    }


@pytest.mark.asyncio
async def test_split_native_cli_restore_keeps_legacy_alias_deletions_with_the_live_record(tmp_path, monkeypatch):
    from mnemos.core.ids import caller_scoped_id
    from mnemos.domain.portability.export import export_memories
    from mnemos.portability.mif import concept_urn

    source = await _open(tmp_path / "source.db")
    try:
        await _seed(source)
        before = await _state(source)
        async with source.transactional() as tx:
            envelope = await export_memories(
                source, tx, user=ROOT_USER, category=None, limit=100, offset=0, owner_id=None, namespace=None,
                include_sidecars=True, include_secrets=True, mpf_version="0.2.0",
            )
    finally:
        await source.close()

    document = envelope.model_dump(mode="json", exclude_none=True)
    legacy_ids = {
        caller_scoped_id(caller_owner="alice", caller_namespace=namespace, envelope_id=name, content="plain text")
        for namespace, name in (("work", "mem_plain"), ("vault", concept_urn("mem_plain")))
    }
    document["deletion_log"].extend(_deletion_entry(alias) for alias in sorted(legacy_ids))
    limit = len(json.dumps(document).encode("utf-8")) + 512
    filler_ids = ["mem_filler_a", "mem_filler_b"]
    document["records"].extend({
        "id": memory_id, "kind": "memory", "payload_version": "mnemos-3.1",
        "payload": {"owner_id": "alice", "namespace": "work", "category": "facts", "content": letter * (limit // 2)},
    } for memory_id, letter in zip(filler_ids, ("a", "b")))
    document["record_count"] = len(document["records"])
    artifact = tmp_path / "split.mpf.json"
    artifact.write_text(json.dumps(document), encoding="utf-8")
    assert artifact.stat().st_size > limit
    monkeypatch.setenv("MNEMOS_IMPORT_REQUEST_BYTES", str(limit))

    target = await _open(tmp_path / "target.db")
    seen: list[str] = []
    _bridge(monkeypatch, target, asyncio.get_running_loop(), seen)
    argv = ["json", "--file", str(artifact), "--preserve-metadata", "--endpoint", "http://restore.invalid"]
    try:
        assert await asyncio.to_thread(memory_import.main, argv) == 0
        after = await _state(target)
    finally:
        await target.close()

    assert len(seen) > 1 and set(seen) == {"preserve_owner=true"}
    assert [row for row in after["memories"] if row["id"] not in filler_ids] == before["memories"]
    assert {row["id"] for row in after["memories"]} == {"mem_plain", "mem_vault", *filler_ids}
    assert {row["memory_id"] for row in after["deleted"]} == {"mem_gone", *legacy_ids}
    assert after["kg"] == before["kg"]
    _assert_groups_and_variants(before, after)


def _envelope(deletion_log: list[dict], records: list[dict] | None = None) -> MPFEnvelope:
    return MPFEnvelope(mpf_version="0.2.0", source_system="test", records=records or [], deletion_log=deletion_log)


async def _import(store, envelope, *, user=ROOT_USER, preserve_owner=True):
    async with store.transactional() as tx:
        return await import_memories(store, tx, envelope=envelope, preserve_owner=preserve_owner, user=user)


def _as_utc(value) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_trusted_restore_reconciles_deletion_records(backend):  # noqa: F811
    _arm, store = backend
    gone = f"mem_{uuid.uuid4().hex[:12]}"

    stats = await _import(store, _envelope([_deletion_entry(gone)]))
    assert stats.sidecars_imported == {"deletion_log": 1}
    rows = await _rows(store, "SELECT * FROM deletion_log WHERE memory_id = ?", gone)
    assert len(rows) == 1
    row = rows[0]
    assert (row["owner_id"], row["namespace"], row["requested_by"], row["request_kind"], row["reason"]) == (
        "alice",
        "work",
        "alice",
        "gdpr_wipe",
        "requested",
    )
    assert row["content_hash"] == "not-recorded"
    assert _as_utc(row["executed_at"]) == datetime(2026, 3, 4, 5, 6, 7, tzinfo=timezone.utc)
    assert _as_utc(row["requested_at"]) == datetime(2026, 3, 4, 5, 0, 0, tzinfo=timezone.utc)

    # The restored record does its job: the id stays deleted for later imports.
    async with store.transactional() as tx:
        assert await deleted_memory_ids(store, {gone}, tx=tx) == {gone}

    again = await _import(store, _envelope([_deletion_entry(gone)]))
    assert again.sidecars_imported == {}
    assert again.sidecars_skipped == {"deletion_log": 1}
    assert len(await _rows(store, "SELECT id FROM deletion_log WHERE memory_id = ?", gone)) == 1


@pytest.mark.asyncio
async def test_deletion_record_never_removes_or_contradicts_a_live_memory(backend):  # noqa: F811
    _arm, store = backend
    live = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, live, "still here")

    stats = await _import(store, _envelope([_deletion_entry(live)]))
    assert stats.sidecars_imported == {}
    assert stats.sidecars_skipped == {"deletion_log": 1}
    assert any(live in error for error in stats.errors)
    assert await _rows(store, "SELECT id FROM deletion_log WHERE memory_id = ?", live) == []
    assert len(await _rows(store, "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL", live)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("user,preserve_owner", [(BOB, False), (ROOT_USER, False), (BOB, True)])
async def test_deletion_records_are_refused_outside_a_trusted_restore(backend, user, preserve_owner):  # noqa: F811
    _arm, store = backend
    gone = f"mem_{uuid.uuid4().hex[:12]}"
    with pytest.raises(HTTPException) as refused:
        await _import(store, _envelope([_deletion_entry(gone)]), user=user, preserve_owner=preserve_owner)
    assert refused.value.status_code == 415
    assert await _rows(store, "SELECT id FROM deletion_log WHERE memory_id = ?", gone) == []
