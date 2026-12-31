"""The import tool does not send records apart from their file's deletion records."""

from __future__ import annotations

import json

from mnemos.domain.portability.concept_ids import public_memory_id
from mnemos.portability import charon as mif_charon
from mnemos.portability.mif import concept_urn
from mnemos.tools import memory_import
from mnemos.tools.memory_import import JsonImporter, MifImporter

DELETION = {"id": "d1", "record_id": "mem_s", "deleted_at": "2026-12-01T00:00:00+00:00"}
RECORD = {"id": "mem_s", "kind": "memory", "payload_version": "mnemos-3.1", "payload": {"content": "text"}}


def _no_post(monkeypatch, cls):
    sent = []
    monkeypatch.setattr(cls, "_post", lambda self, memories: sent.append(memories) or (len(memories), 0))
    return sent


def test_mif_bundle_with_deletion_records_is_not_sent(tmp_path, monkeypatch):
    bundle = tmp_path / "bundle"
    mif_charon.export_bundle([{"id": "mem_s", "content": "text", "category": "facts"}], bundle, mode="full")
    monkeypatch.setattr(mif_charon, "bundle_deletion_records", lambda src: [{"mnemos:id": "mem_s"}])
    sent = _no_post(monkeypatch, MifImporter)
    result = MifImporter(source=str(bundle), preserve_metadata=True).run()
    assert sent == [] and result["imported"] == 0 and result["failed"] >= 1


def test_mif_bundle_without_deletion_records_is_sent(tmp_path, monkeypatch):
    bundle = tmp_path / "bundle"
    mif_charon.export_bundle([{"id": "mem_s", "content": "text", "category": "facts"}], bundle, mode="full")
    assert mif_charon.bundle_deletion_records(bundle) == []
    sent = _no_post(monkeypatch, MifImporter)
    assert MifImporter(source=str(bundle), preserve_metadata=True).run()["imported"] == 1 and len(sent) == 1


def test_mpf_envelope_with_deletion_records_needs_the_restore_path(tmp_path, monkeypatch):
    path = tmp_path / "export.json"
    path.write_text(json.dumps({"mpf_version": "0.2.0", "records": [RECORD], "deletion_log": [DELETION]}))
    sent = _no_post(monkeypatch, JsonImporter)
    result = JsonImporter(file_path=str(path)).run()
    assert sent == [] and result["imported"] == 0 and result["failed"] >= 1


def test_jsonl_trailer_with_deletion_records_needs_the_restore_path(tmp_path, monkeypatch):
    path = tmp_path / "export.jsonl"
    trailer = {"mpf_sidecars": True, "deletion_log": [DELETION]}
    path.write_text(json.dumps({"id": "mem_s", "content": "text"}) + "\n" + json.dumps(trailer) + "\n")
    sent = _no_post(monkeypatch, JsonImporter)
    result = JsonImporter(file_path=str(path)).run()
    assert sent == [] and result["imported"] == 0 and result["failed"] >= 1


def test_oversized_native_urn_group_is_refused_before_submission(tmp_path, monkeypatch):
    path = tmp_path / "export.json"
    record = {**RECORD, "payload": {"content": "a" * 600}}
    deletion = {**DELETION, "record_id": concept_urn(record["id"]), "reason": "b" * 600}
    path.write_text(json.dumps({
        "mpf_version": "0.2.0", "source_system": "mnemos", "records": [record], "deletion_log": [deletion],
    }), encoding="utf-8")
    monkeypatch.setattr(memory_import, "_request_bytes", lambda: 1200)
    sent = []
    monkeypatch.setattr(JsonImporter, "_post_envelope", lambda *args: sent.append(args) or (0, 0, True))
    result = JsonImporter(str(path), preserve_metadata=True).run()
    assert result["imported"] == 0 and result["failed"] == 1
    assert not sent


def test_split_keeps_public_copy_with_its_native_deletion():
    retained = concept_urn("foreign")
    stored = public_memory_id("alice", retained, concept_urn(RECORD["id"]))
    copy = {**RECORD, "id": stored, "payload": {
        "owner_id": "alice", "content": "copy " * 60, "metadata": {"mif": {"foreign": True, "id": retained}},
    }}
    other = {**RECORD, "id": "mem_other", "payload": {"content": "other " * 130}}
    envelope = {"mpf_version": "0.2.0", "source_system": "mnemos", "records": [copy, other], "deletion_log": [DELETION]}

    requests = memory_import.split_envelope(envelope, limit=1300)

    assert len(requests) == 2
    assert requests[0]["records"] == [copy]
    assert requests[0]["deletion_log"] == [DELETION]
    assert requests[1]["records"] == [other]
