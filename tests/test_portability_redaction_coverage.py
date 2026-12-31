"""Default exports apply one redaction policy on every writer and field shape."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.domain.portability.serializers import (
    _deletion_log_to_entry,
    _kg_triple_to_entry,
    _memory_to_record,
    _memory_version_to_entry,
    redact_metadata,
)
from mnemos.persistence.sqlite import SqliteBackend
from mnemos.portability import charon, mif
from mnemos.tools import mpf_to_mif
from mnemos.tools.export_memories_for_docling import _readable
from mnemos.tools.mpf_records import flatten_memory_record

TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3


def _memory(**extra):
    row = {
        "id": "mem_redact_1",
        "content": f"key is {TOKEN} here",
        "category": "facts",
        "namespace": "work",
        "owner_id": "alice",
        "metadata": {"note": "plain"},
        "created": "2026-01-01T00:00:00+00:00",
    }
    row.update(extra)
    return row


def _bundle_text(root) -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in root.rglob("*") if path.is_file())


def test_bundle_writer_redacts_by_default(tmp_path):
    charon.export_bundle([_memory()], tmp_path / "default")
    charon.export_bundle([_memory()], tmp_path / "full", mode="full")
    assert TOKEN not in _bundle_text(tmp_path / "default")
    assert TOKEN in _bundle_text(tmp_path / "full")


def test_bundle_writer_records_vault_flags(tmp_path):
    plain = charon.export_bundle([_memory()], tmp_path / "plain")
    vault = charon.export_bundle([_memory(namespace="vault")], tmp_path / "vault", mode="full", include_secrets=False)
    full = charon.export_bundle([_memory(namespace="vault")], tmp_path / "full", redact_vault=False, mode="full")
    assert "vault_included" not in plain
    assert (vault["vault_included"], vault["vault_redacted"]) == (True, True)
    assert (full["vault_included"], full["vault_redacted"]) == (True, False)


def test_graph_entry_redacts_predicate_and_types():
    row = {
        "id": "kg_1",
        "subject": "a",
        "predicate": f"uses {TOKEN}",
        "object": "b",
        "subject_type": TOKEN,
        "object_type": "thing",
    }
    assert TOKEN not in json.dumps(_kg_triple_to_entry(row, mpf_version="0.2.0", redact_secrets=True))
    assert TOKEN in json.dumps(_kg_triple_to_entry(row, mpf_version="0.2.0", redact_secrets=False))


def test_metadata_keys_and_lists_are_redacted():
    cleaned = redact_metadata({TOKEN: "v", "list": [TOKEN, {"k": TOKEN}], TOKEN + "x": 1})
    assert TOKEN not in json.dumps(cleaned)
    # Both redacted keys survive as separate entries.
    assert len(cleaned) == 3
    assert TOKEN not in json.dumps(redact_metadata([TOKEN, {"k": [TOKEN]}]))


@pytest.mark.parametrize("as_json", [False, True])
def test_exports_apply_recorded_metadata_paths_before_projection(tmp_path, as_json):
    recorded_value = "north meadow"
    metadata = {
        "tags": [recorded_value, "public"],
        "origin": {"kind": "manual", "ref": "field notes", "title": recorded_value},
        "notes": {TOKEN: [recorded_value, "second"]},
        "secret_redact_metadata": [["tags", 0], ["origin", "title"], ["notes", TOKEN, 0]],
    }
    archive_metadata = {"label": "south meadow", "note": "retained", "secret_redact_metadata": [["label"]]}
    live = _memory(content="plain text", metadata=json.dumps(metadata) if as_json else metadata)
    history = {**live, "memory_id": live["id"], "version_num": 1}
    archived = {**live, "archive": {"memory": _memory(content="archived text", metadata=archive_metadata)}}

    payload = _memory_to_record(archived, redact_secrets=True).payload
    version = _memory_version_to_entry(history, redact_secrets=True)
    mif_history = charon._redact_row(history)["metadata"]
    for exported in (payload["metadata"], version["metadata"], json.loads(mif_history) if as_json else mif_history):
        assert exported["tags"] == ["[REDACTED]", "public"]
        assert exported["notes"] == {"[REDACTED]": ["[REDACTED]", "second"]}
        assert recorded_value not in json.dumps(exported)
    assert recorded_value not in json.dumps(payload.get("origin"))
    assert payload["archive"]["memory"]["metadata"] == {"label": "[REDACTED]", "note": "retained"}
    assert charon._redact_row(archived)["archive"] == payload["archive"]
    assert recorded_value in json.dumps(_memory_to_record(live).payload)

    root = tmp_path / "share"
    charon.export_bundle([live], root, mode=mif.SHAREABLE)
    entries, _, _ = charon.read_bundle(root)
    (projected, _, _, _), = entries
    assert "public" in projected["metadata"]["tags"]
    assert recorded_value not in _bundle_text(root)


def test_mif_digest_projection_keeps_a_recorded_metadata_redaction():
    body = "ordinary text"
    metadata = {
        mif.ENVELOPE_KEY: {"v": 1, "content_sha": mif._content_sha(body)},
        "secret_redact_metadata": [[mif.ENVELOPE_KEY, "content_sha"]],
    }
    cleaned = charon._redact_row(_memory(content=body, metadata=metadata))
    assert cleaned["metadata"][mif.ENVELOPE_KEY]["content_sha"] == "[REDACTED]"


@pytest.mark.parametrize("same_body", [True, False])
def test_preserved_mif_text_follows_the_parent_redaction(tmp_path, same_body):
    from mnemos.domain.federation.native_bridge import _redacted_row

    body = "a blue meadow beyond town"
    copied = body if same_body else "blue meadow"
    expected = "a [REDACTED] beyond town" if same_body else "[REDACTED]"
    envelope = {
        "v": 1,
        "foreign": True,
        "id": mif.concept_urn("original"),
        "content_sha": mif._content_sha(body),
        "summary": copied,
        "embedding": {"sourceText": copied},
    }
    metadata = {mif.ENVELOPE_KEY: envelope, "secret_redact_spans": [[2, 13]]}
    row = _memory(content=body, metadata=metadata)
    history = {**row, "memory_id": row["id"], "version_num": 1}
    archived = _memory(content="archived", archive={"memory": row})
    for exported in (
        _memory_to_record(row, redact_secrets=True).payload,
        _memory_version_to_entry(history, redact_secrets=True),
        _memory_to_record(archived, redact_secrets=True).payload["archive"]["memory"],
        charon._redact_row(row),
        _redacted_row(row),
    ):
        preserved = exported["metadata"][mif.ENVELOPE_KEY]
        assert preserved["summary"] == preserved["embedding"]["sourceText"] == expected
    assert _memory_to_record(row).payload["metadata"][mif.ENVELOPE_KEY]["summary"] == copied

    envelope.pop("embedding")
    assert mif.memory_to_concept(charon._redact_row(row), mode=mif.SHAREABLE)["summary"] == expected
    charon.export_bundle([row], tmp_path / "share", mode=mif.SHAREABLE)
    assert "blue meadow" not in _bundle_text(tmp_path / "share")


def test_variant_without_coordinates_uses_the_parent_policy():
    from mnemos.api.routes.narrate import _render_narration
    from mnemos.domain.federation.native_bridge import _redacted_row

    row = _memory(content="a blue meadow beyond town", metadata={"secret_redact_spans": [[2, 13]]})
    variant = {"compressed_content": "blue meadow", "engine_id": "apollo"}
    assert _render_narration(row, variant, "prose", redact=True) == "[REDACTED]"
    feed = _redacted_row({**row, **variant, "journal_compressed": "blue meadow", "stored_compressed_content": None})
    assert feed["content"] == "a [REDACTED] beyond town"
    assert feed["compressed_content"] == "[REDACTED]"
    assert "blue meadow" not in json.dumps(feed)


@pytest.mark.parametrize("stored_copy", [{"stored_compressed_content": None}, {"stored_compressed_content": ""}, {}])
def test_derived_text_uses_the_stored_compressed_copy_when_projected(stored_copy):
    from mnemos.core.secret_detection import redact_derived_text

    body = "brief winter memo"
    source = {
        "compressed_content": body,
        "metadata": {"secret_redact_fields": {"compressed_content": [[6, 12]]}},
        **stored_copy,
    }
    expected = None if stored_copy else "brief [REDACTED] memo"
    assert redact_derived_text(body, source) == expected


@pytest.mark.parametrize("archived", [False, True])
def test_mpf_conversion_preserves_text_after_recorded_spans(tmp_path, archived):
    body = "First extraordinary long description and last words."
    masked = "First [REDACTED] and last words."
    spans = [[6, body.index(" and")]]
    meta = {"secret_redact_fields": {"content": spans}, "secret_redact_spans": spans}
    raw = _memory(content=body, verbatim_content=body, metadata=meta)
    history = _memory_version_to_entry({**raw, "memory_id": raw["id"], "version_num": 1}, redact_secrets=True)
    assert history["content"] == history["verbatim_content"] == masked
    assert charon._redact_row(history) == history
    if archived:
        raw = _memory(content=f"ARCHIVED:{raw['id']}", archived_at="2026-01-02T00:00:00Z", archive={"memory": raw})

    record = _memory_to_record(raw, redact_secrets=True)
    row = flatten_memory_record(record.model_dump())
    assert next(_readable([raw]))["content"] == next(_readable([row]))["content"] == masked
    assert charon._redact_row(charon._redact_row(raw)) == charon._redact_row(raw)

    root = tmp_path / "converted"
    charon.export_bundle([row], root, mode=mif.SHAREABLE)
    entries, _, _ = charon.read_bundle(root)
    (converted, _, _, _), = entries
    assert converted["content"] == masked

    path = tmp_path / "export.mpf.json"
    path.write_text(MPFEnvelope(records=[record]).model_dump_json(), encoding="utf-8")
    bundle = tmp_path / "from-mpf"
    mpf_to_mif.convert(str(path), str(bundle), drop_unsupported_sidecars=archived)
    entries, _, _ = charon.read_bundle(bundle)
    (converted, _, _, _), = entries
    assert converted["content"] == masked


@pytest.mark.parametrize("stored", [[f"note {TOKEN}"], json.dumps([f"note {TOKEN}"])])
def test_bundle_row_redacts_list_metadata(stored):
    assert TOKEN not in json.dumps(charon._redact_row({"id": "m", "metadata": stored}))


@pytest.mark.parametrize(
    "origin",
    [
        {"kind": "no-such-kind", "ref": "x"},
        {"kind": "url"},
        {"kind": "url", "ref": "https://example.org/a", "unexpected": 1},
        "not-an-object",
    ],
)
def test_malformed_stored_origin_does_not_stop_an_export(origin):
    cleaned = redact_metadata({"origin": origin, "note": "kept"})
    assert cleaned == {"note": "kept"}
    record = _memory_to_record(_memory(metadata={"origin": origin, "note": "kept"}), redact_secrets=True)
    assert record.payload["metadata"] == {"note": "kept"}


@pytest.mark.asyncio
async def test_backend_export_survives_malformed_origin(tmp_path):
    backend = SqliteBackend(tmp_path / "store.db", SimpleNamespace())
    await backend.open()
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id="mem_1",
                content="plain text",
                category="facts",
                subcategory=None,
                metadata_json=json.dumps({"origin": {"kind": "no-such-kind", "ref": "x"}, "note": "kept"}),
                quality_rating=75,
                owner_id="alice",
                namespace="work",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content="plain text",
                embedding=None,
                created=None,
                updated=None,
            )
        manifest = await charon.export_bundle_from_backend(backend, tmp_path / "bundle")
        full = await charon.export_bundle_from_backend(backend, tmp_path / "full", mode="full")
    finally:
        await backend.close()
    assert manifest["count"] == 1 and full["count"] == 1
    assert '"note": "kept"' in (tmp_path / "full" / "_sidecars" / "memories.jsonl").read_text(encoding="utf-8")


def test_json_text_containers_are_decoded_before_serialization():
    version = {
        "id": "v1",
        "memory_id": "mem_1",
        "version_num": 1,
        "content": "c",
        "merge_parents": "[]",
    }
    assert "merge_parents" not in _memory_version_to_entry(version, mpf_version="0.2.0")
    version["merge_parents"] = '["p1", "p2"]'
    assert _memory_version_to_entry(version, mpf_version="0.2.0")["merge_parents"] == ["p1", "p2"]
    entry = _deletion_log_to_entry(
        {
            "id": "d1",
            "memory_id": "mem_1",
            "executed_at": "2026-01-01T00:00:00+00:00",
            "source": '["rest", "delete"]',
        },
        mpf_version="0.2.0",
    )
    assert entry["metadata"]["_mnemos_source"] == ["rest", "delete"]
