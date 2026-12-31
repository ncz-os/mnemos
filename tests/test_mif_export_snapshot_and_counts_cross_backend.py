"""Bundle export: one read snapshot, and a report that accounts for every row.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import json
import uuid
from types import SimpleNamespace

import pytest

from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)


async def _add(store, memory_id: str, *, namespace: str = "work", content: str = "plain text") -> None:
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
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            created=None,
            updated=None,
        )


async def _add_triple(store, memory_id: str) -> str:
    triple_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject=memory_id,
            predicate="relates_to",
            obj="thing",
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=1.0,
            created=None,
            owner_id="alice",
            namespace="work",
        )
    return triple_id


def _sidecar(root, name: str) -> list[dict]:
    path = root / "_sidecars" / name
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


@pytest.mark.asyncio
async def test_export_reads_pages_and_sidecars_from_one_snapshot(backend, tmp_path, monkeypatch):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    first, late = f"snap-{tag}-a", f"snap-{tag}-late"
    await _add(store, first)
    real = charon._stream_concepts_and_memories_sidecar
    written: list[str] = []
    writer = store
    if arm == "sqlite":
        # This backend serializes one connection, so a concurrent writer is
        # another process in practice: a second connection to the same file.
        from mnemos.persistence.sqlite import SqliteBackend

        writer = SqliteBackend(tmp_path / "apikeys.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        await writer.open()

    async def write_then_stream(*args, **kwargs):
        # Rows committed after the export took its first page.
        await _add(writer, late)
        written.append(await _add_triple(writer, first))
        return await real(*args, **kwargs)

    monkeypatch.setattr(charon, "_stream_concepts_and_memories_sidecar", write_then_stream)
    try:
        manifest = await charon.export_bundle_from_backend(
            store, tmp_path / "bundle", owner_id="alice", namespace="work", mode="full", page_size=1
        )
    finally:
        if writer is not store:
            await writer.close()
    assert written, f"{arm}: the concurrent write did not run"
    assert manifest["consistent_snapshot"] is True
    ids = {row["id"] for row in _sidecar(tmp_path / "bundle", "memories.jsonl")}
    assert first in ids and late not in ids, arm
    triples = {row["id"] for row in _sidecar(tmp_path / "bundle", "kg_triples.jsonl")}
    assert written[0] not in triples, f"{arm}: a sidecar row newer than the concept pages was exported"

    # The rows are there for the next export.
    monkeypatch.setattr(charon, "_stream_concepts_and_memories_sidecar", real)
    after = await charon.export_bundle_from_backend(
        store, tmp_path / "after", owner_id="alice", namespace="work", mode="full"
    )
    assert late in {row["id"] for row in _sidecar(tmp_path / "after", "memories.jsonl")}
    assert written[0] in {row["id"] for row in _sidecar(tmp_path / "after", "kg_triples.jsonl")}
    assert after["consistent_snapshot"] is True


@pytest.mark.asyncio
async def test_export_without_snapshot_support_still_exports(backend, tmp_path, monkeypatch):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    await _add(store, f"plain-{tag}")
    real = type(store).transactional

    def refusing(self, **options):
        if options.get("readonly"):
            raise ValueError("read-only transactions are not available")
        return real(self, **options)

    monkeypatch.setattr(type(store), "transactional", refusing)
    manifest = await charon.export_bundle_from_backend(store, tmp_path / "bundle", owner_id="alice", namespace="work")
    assert manifest["consistent_snapshot"] is False and manifest["count"] == 1, arm


@pytest.mark.asyncio
async def test_export_report_counts_vault_rows_left_out(backend, tmp_path):  # noqa: F811
    arm, store = backend
    tag = uuid.uuid4().hex[:10]
    await _add(store, f"open-{tag}")
    await _add(store, f"vault-{tag}-1", namespace="vault", content="held back one")
    await _add(store, f"vault-{tag}-2", namespace="vault", content="held back two")

    shareable = await charon.export_bundle_from_backend(store, tmp_path / "share", owner_id="alice")
    assert shareable["count"] == 1 and shareable["vault_memories_omitted"] == 2, arm
    on_disk = json.loads((tmp_path / "share" / "mif-manifest.json").read_text(encoding="utf-8"))
    assert "vault_memories_omitted" not in on_disk, "a shareable bundle must not describe the vault"
    text = "\n".join(p.read_text(encoding="utf-8") for p in (tmp_path / "share").rglob("*") if p.is_file())
    assert "held back" not in text and f"vault-{tag}" not in text

    full = await charon.export_bundle_from_backend(store, tmp_path / "full", owner_id="alice", mode="full")
    assert full["count"] == 1 and full["vault_memories_omitted"] == 2
    on_disk = json.loads((tmp_path / "full" / "mif-manifest.json").read_text(encoding="utf-8"))
    assert on_disk["vault_memories_omitted"] == 2

    complete = await charon.export_bundle_from_backend(
        store, tmp_path / "complete", owner_id="alice", mode="full", include_vault=True, redact_vault=False
    )
    assert complete["count"] == 3 and "vault_memories_omitted" not in complete

    scoped = await charon.export_bundle_from_backend(store, tmp_path / "scoped", owner_id="alice", namespace="work")
    assert "vault_memories_omitted" not in scoped, "a namespace-scoped export has no vault rows in scope"


def test_dict_export_reports_vault_rows_left_out(tmp_path):
    rows = [
        {"id": "mem_open", "content": "plain", "category": "facts", "namespace": "work"},
        {"id": "mem_vault", "content": "held back", "category": "facts", "namespace": "vault"},
    ]
    report = charon.export_bundle(rows, tmp_path / "bundle")
    assert report["count"] == 1 and report["vault_memories_omitted"] == 1
    on_disk = json.loads((tmp_path / "bundle" / "mif-manifest.json").read_text(encoding="utf-8"))
    assert "vault_memories_omitted" not in on_disk
