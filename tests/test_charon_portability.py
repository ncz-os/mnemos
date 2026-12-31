import asyncio
import json
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from mnemos.portability import charon, mif
from tests.test_charon_backend_roundtrip import _CaptureBackend, _write_bundle_sidecar, available_capture_backend_scope  # noqa: F401
from tests.test_charon_streaming_export_p009 import _StreamBackend


def test_markdown_trailing_lines():
    concept = mif.memory_to_concept({"id": "m", "content": "line\n\n"})
    assert mif.markdown_to_concept(mif.concept_to_markdown(concept))["content"] == "line\n\n"


def test_concept_tags():
    origin = {"kind": "url", "ref": "https://example.org/record"}
    concept = mif.memory_to_concept(
        {"id": "m", "category": "facts", "subcategory": "one", "metadata": {"tags": ["red", "blue"], "origin": origin}}
    )
    metadata = mif.concept_to_memory(concept)["metadata"]
    assert metadata["tags"] == ["red", "blue"]
    assert metadata["origin"] == origin


def test_concept_rating():
    concept = mif.memory_to_concept({"id": "m", "quality_rating": 92})
    assert mif.concept_to_memory(concept)["quality_rating"] == 92


def test_timestamp_format():
    concept = mif.memory_to_concept({"id": "m", "content": "text", "created": "2026-01-01 00:00:00"})
    assert concept["created"] == "2026-01-01T00:00:00+00:00"
    assert not mif.validate_concept(concept)
    concept["created"] = "yesterday"
    assert mif.validate_concept(concept)


@pytest.mark.parametrize("manifest", [{"count": 2}, {"count": 2, "concepts": []}, {"count": 0, "concepts": {}}])
def test_manifest_concepts(tmp_path, manifest):
    (tmp_path / charon.MANIFEST_NAME).write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        charon.import_bundle(tmp_path)


@pytest.mark.asyncio
async def test_interrupted_export(tmp_path):
    with pytest.raises(asyncio.CancelledError):
        await charon.export_bundle_from_backend(
            _StreamBackend(1),
            tmp_path,
            on_progress=Mock(side_effect=asyncio.CancelledError),
            mode="full",
            include_history=True,
        )
    assert list(tmp_path.rglob("*.md"))
    with pytest.raises(ValueError, match="incomplete"):
        charon.import_bundle(tmp_path)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["allocate", "count"])
async def test_spool_cleanup(tmp_path, monkeypatch, stage):
    if stage == "allocate":
        allocate = charon.tempfile.NamedTemporaryFile

        def open_index(**kwargs):
            if kwargs["prefix"] == ".charon-entries-":
                raise OSError("allocate")
            return allocate(**kwargs)

        monkeypatch.setattr(charon.tempfile, "NamedTemporaryFile", open_index)
    else:
        monkeypatch.setattr(charon, "_count_index_lines", Mock(side_effect=OSError("count")))
    with pytest.raises(OSError, match=stage):
        await charon.export_bundle_from_backend(_StreamBackend(1), tmp_path, mode="full", include_history=True)
    assert not list(tmp_path.glob("*.tmp"))


@pytest.mark.asyncio
async def test_sidecar_close(tmp_path, monkeypatch):
    original = charon._private_export_open

    def open_file(path, **kwargs):
        if path.name == charon.MEMORIES_SIDECAR:
            return Mock(close=Mock(side_effect=OSError("close")))
        return original(path, **kwargs)

    monkeypatch.setattr(charon, "_private_export_open", open_file)
    with pytest.raises(OSError, match="close"):
        await charon.export_bundle_from_backend(_StreamBackend(1), tmp_path, mode="full", include_history=True)
    assert not (tmp_path / charon.MANIFEST_NAME).exists()
    with pytest.raises(ValueError, match="interrupted"):
        await charon.export_bundle_from_backend(_StreamBackend(1), tmp_path, mode="full", include_history=True)
    with pytest.raises(ValueError, match="progress"):
        await charon.export_bundle_from_backend(
            _StreamBackend(1),
            tmp_path / "second",
            on_progress=Mock(side_effect=ValueError("progress")),
            mode="full",
            include_history=True,
        )


@pytest.mark.asyncio
async def test_decimal_fields(tmp_path):
    source = _StreamBackend(1)
    source.memories.fetch_memory_export = AsyncMock(
        return_value=[
            dict(
                id="m",
                content="text",
                created="2026-01-01",
                quality_rating=Decimal("50"),
                permission_mode=Decimal("600"),
            )
        ]
    )
    await charon.export_bundle_from_backend(source, tmp_path, mode="full", include_history=True)
    target = _CaptureBackend()
    await charon.import_bundle_to_backend(target, tmp_path, preserve_owner=True)
    row = target.memories.inserted[0]
    assert row["quality_rating"] == 50 and type(row["quality_rating"]) is int
    assert row["permission_mode"] == 600 and type(row["permission_mode"]) is int


@pytest.mark.asyncio
async def test_concept_type(tmp_path):
    charon.export_bundle([dict(id="m", content="text", category="facts", mif_type="procedural")], tmp_path, mode="full")
    target = _CaptureBackend()
    await charon.import_bundle_to_backend(target, tmp_path, preserve_owner=True)
    row = target.memories.inserted[0]
    assert mif.resolve_mif_type(dict(category=row["category"], metadata=row["metadata_json"])) == "procedural"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "native", [{"metadata": {"k": 1}}, {"metadata": {"k": 2}, "metadata_json": json.dumps({"k": 1})}]
)
async def test_audit_metadata(tmp_path, monkeypatch, native):
    from mnemos.core import config
    from mnemos.workers import audit_sealer

    charon.export_bundle([dict(id="m", content="text")], tmp_path, mode="full")
    _write_bundle_sidecar(tmp_path, "memories", charon.MEMORIES_SIDECAR, [dict(id="m", **native)])
    target = _CaptureBackend()
    target.audit_chain = object()
    audit = AsyncMock()
    monkeypatch.setattr(charon, "_write_charon_import_audit_entry", audit)
    monkeypatch.setattr(config, "get_settings", Mock(return_value=SimpleNamespace(server=Mock())))
    monkeypatch.setattr(audit_sealer, "audit_chain_enabled", lambda: True)
    await charon.import_bundle_to_backend(target, tmp_path, preserve_owner=True)
    assert audit.await_args.kwargs["metadata"] == json.loads(target.memories.inserted[0]["metadata_json"]) == {"k": 1}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "opt_in,included,redacted", [(True, True, False), (False, True, False), (True, True, True), (True, False, False)]
)
async def test_restore_mode(tmp_path, opt_in, included, redacted):
    ns = mif.VAULT_NAMESPACE
    manifest = charon.export_bundle(
        [dict(id="m", content="text", namespace=ns)], tmp_path, redact_vault=False, mode="full"
    )
    manifest.update(vault_included=included, vault_redacted=redacted)
    (tmp_path / charon.MANIFEST_NAME).write_text(json.dumps(manifest))
    _write_bundle_sidecar(
        tmp_path,
        "memories",
        charon.MEMORIES_SIDECAR,
        [dict(id="m", namespace=ns, metadata={"k": 1}, verbatim_content="original")],
    )
    row = dict(id="v", memory_id="m", namespace=ns)
    _write_bundle_sidecar(tmp_path, "memory_versions", charon.MEMORY_VERSIONS_SIDECAR, [row])
    _write_bundle_sidecar(
        tmp_path, "kg_triples", charon.KG_TRIPLES_SIDECAR, [dict(row, subject="s", predicate="p", object="o")]
    )
    _write_bundle_sidecar(tmp_path, "compression", charon.COMPRESSION_SIDECAR, [row])
    target = _CaptureBackend()
    # Vault consent is part of a trusted restore; on its own it restores nothing.
    alone = await charon.import_bundle_to_backend(_CaptureBackend(), tmp_path, redact_vault=not opt_in)
    assert alone["memories_inserted"] == 0
    report = await charon.import_bundle_to_backend(target, tmp_path, redact_vault=not opt_in, preserve_owner=True)
    restore = opt_in and included and not redacted
    # Without restore consent the vault memory is not imported at all.
    assert len(target.memories.inserted) == int(restore)
    if restore:
        memory = target.memories.inserted[0]
        assert json.loads(memory["metadata_json"]).get("k") == 1
        assert memory["verbatim_content"] == "original"
    for key in ("memory_versions_inserted", "kg_triples_inserted", "compressed_variants_inserted"):
        assert report[key] == int(restore)


@pytest.mark.asyncio
@pytest.mark.parametrize("affected", [0, 1])
async def test_sidecar_counts(tmp_path, affected):
    from mnemos.persistence import sqlite

    charon.export_bundle([dict(id="m", content="text")], tmp_path, mode="full")
    row = dict(id="v", memory_id="m", subject="s", predicate="p", object="o")
    target = _CaptureBackend()
    conn = Mock()
    conn.execute.return_value.rowcount = affected
    for repo, method, name, filename in [
        (target.kg_triples, sqlite.SqliteKGRepository.insert_kg_triple, "kg_triples", charon.KG_TRIPLES_SIDECAR),
        (
            target.memory_versions,
            sqlite.SqliteVersionRepository.insert_memory_version,
            "memory_versions",
            charon.MEMORY_VERSIONS_SIDECAR,
        ),
        (
            target.compression,
            sqlite.SqliteCompressionRepository.insert_compressed_variant,
            "compression",
            charon.COMPRESSION_SIDECAR,
        ),
    ]:
        _write_bundle_sidecar(tmp_path, name, filename, [row])
        repo._conn = lambda tx: conn
        setattr(repo, method.__name__, method.__get__(repo))
    report = await charon.import_bundle_to_backend(target, tmp_path, preserve_owner=True)
    assert conn.execute.call_count == 3
    for call in conn.execute.call_args_list:
        sql, params = call.args
        assert sql.count("?") == len(params)
    for key in ("memory_versions_inserted", "kg_triples_inserted", "compressed_variants_inserted"):
        assert report[key] == affected


@pytest.mark.asyncio
async def test_db2_empty_filters():
    from mnemos.persistence.db2 import Db2MemoryRepository

    cursor = SimpleNamespace(
        description=None, execute=AsyncMock(), fetchall=AsyncMock(return_value=[]), close=AsyncMock()
    )
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=lambda: cursor))
    for value in ("", None):
        await Db2MemoryRepository().fetch_memory_export(
            tx, effective_owner=value, effective_ns=value, category=value, limit=10, offset=0
        )
    first, second = cursor.execute.await_args_list
    assert first == second
    sql, params = first.args
    assert sql.count("?") == len(params) == 3
