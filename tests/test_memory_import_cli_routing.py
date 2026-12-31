"""The import CLI sends identified records through the import endpoint."""

from __future__ import annotations

import io
import json
import urllib.error
import urllib.parse

import pytest

from mnemos.portability import charon
from mnemos.tools import memory_import


@pytest.fixture
def calls(monkeypatch):
    seen: list[dict] = []

    def _urlopen(request, timeout=None):
        url = urllib.parse.urlsplit(request.full_url)
        body = json.loads(request.data)
        seen.append({"path": url.path, "query": url.query, "body": body})
        records = body.get("records", [])
        payload = {"imported": len(records), "skipped": 0, "failed": 0} if url.path == "/v1/import" else {}
        response = io.BytesIO(json.dumps(payload).encode("utf-8"))
        response.status = 200
        response.__enter__ = lambda *a: response
        response.__exit__ = lambda *a: False
        return response

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)
    return seen


def _run(*argv: str) -> int:
    return memory_import.main([*argv, "--endpoint", "http://cli.invalid"])


@pytest.mark.parametrize("trusted", [False, True])
def test_record_only_batches_count_encoded_text_and_concept_names(monkeypatch, calls, trusted):
    from mnemos.portability.mif import concept_urn

    monkeypatch.setattr(memory_import, "_request_bytes", lambda: 1300)
    importer = memory_import.BaseImporter(preserve_metadata=trusted)
    records = [{"id": concept_urn(str(index)), "content": "é" * 100} for index in range(3)]
    importer._public_aliases = {row["id"]: concept_urn("source-" + row["id"]) for row in records}
    assert importer._post(records) == (3, 0)
    assert len(calls) == 3
    for call, row in zip(calls, records):
        envelope = call["body"]
        assert len(json.dumps(envelope).encode("utf-8")) <= 1300
        assert envelope["public_aliases"] == {row["id"]: importer._public_aliases[row["id"]]}
        assert [record["id"] for record in envelope["records"]] == [row["id"]]


def test_record_only_import_checks_each_record_before_sending(monkeypatch, calls):
    monkeypatch.setattr(memory_import, "_request_bytes", lambda: 1000)
    importer = memory_import.BaseImporter(preserve_metadata=True)
    importer.MPF_BATCH_SIZE = 1
    assert importer._post([{"id": "one", "content": "short"}, {"id": "two", "content": "x" * 1000}]) == (0, 2)
    assert not calls


def test_json_records_with_ids_use_the_import_endpoint(tmp_path, calls):
    source = tmp_path / "in.json"
    source.write_text(
        json.dumps(
            [
                {
                    "id": "mem_src_1",
                    "content": "carried",
                    "category": "facts",
                    "owner_id": "someone-else",
                    "namespace": "elsewhere",
                    "permission_mode": 644,
                    "created": "2026-01-02T03:04:05+00:00",
                    "tags": ["t1"],
                },
                {"content": "fresh note"},
            ]
        ),
        encoding="utf-8",
    )
    assert _run("json", "--file", str(source)) == 0

    imports = [call for call in calls if call["path"] == "/v1/import"]
    creates = [call for call in calls if call["path"] == "/v1/memories"]
    assert len(imports) == 1 and imports[0]["query"] == ""
    (record,) = imports[0]["body"]["records"]
    assert record["id"] == "mem_src_1"
    assert record["payload"]["content"] == "carried"
    assert record["payload"]["created"] == "2026-01-02T03:04:05+00:00"
    assert record["payload"]["metadata"]["tags"] == ["t1"]
    # Ownership and access mode are the server's to assign on this path.
    assert not {"owner_id", "namespace", "permission_mode"} & set(record["payload"])
    assert [call["body"]["content"] for call in creates] == ["fresh note"]
    assert "id" not in creates[0]["body"]


def test_mpf_envelope_without_preserve_keeps_record_ids(tmp_path, calls):
    source = tmp_path / "in.mpf.json"
    source.write_text(
        json.dumps(
            {
                "mpf_version": "0.1.1",
                "records": [
                    {
                        "id": "mem_src_2",
                        "kind": "memory",
                        "payload_version": "mnemos-3.1",
                        "payload": {"content": "enveloped", "category": "facts"},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    assert _run("json", "--file", str(source)) == 0
    assert [(call["path"], call["query"]) for call in calls] == [("/v1/import", "")]
    assert calls[0]["body"]["records"][0]["id"] == "mem_src_2"


def test_preserve_metadata_still_requests_the_trusted_restore(tmp_path, calls):
    source = tmp_path / "in.json"
    source.write_text(json.dumps([{"id": "mem_src_3", "content": "kept", "owner_id": "alice"}]), encoding="utf-8")
    assert _run("json", "--file", str(source), "--preserve-metadata") == 0
    assert [(call["path"], call["query"]) for call in calls] == [("/v1/import", "preserve_owner=true")]
    assert calls[0]["body"]["records"][0]["payload"]["owner_id"] == "alice"


@pytest.mark.parametrize("jsonl", [False, True])
def test_native_mpf_cli_restores_blank_bodies_without_populated_sidecars(tmp_path, calls, jsonl):
    source = tmp_path / ("backup.jsonl" if jsonl else "backup.json")
    records = [
        {
            "id": f"mem_blank_{i}", "kind": "memory", "payload_version": "mnemos-3.1",
            "payload": {"content": body, "category": category},
        }
        for i, (body, category) in enumerate((("", ""), ("  \t ", ""), ("plain body", None)))
    ]
    if jsonl:
        content = "\n".join(json.dumps(record) for record in records)
    else:
        content = json.dumps({
            "mpf_version": "0.2.0", "source_system": "mnemos", "records": records,
            "kg_triples": [], "memory_versions": [], "deletion_log": [],
        })
    source.write_text(content, encoding="utf-8")
    argv = ["json", "--file", str(source), *(["--jsonl"] if jsonl else [])]
    assert _run(*argv, "--preserve-metadata") == 0
    (call,) = calls
    assert call["query"] == "preserve_owner=true" and call["body"]["source_system"] == "mnemos"
    assert [(row["payload"]["content"], row["payload"]["category"]) for row in call["body"]["records"]] == [
        ("", ""), ("  \t ", ""), ("plain body", None),
    ]
    calls.clear()
    assert _run(*argv) == 0
    (call,) = calls
    assert [row["id"] for row in call["body"]["records"]] == [records[-1]["id"]]


def test_mif_cli_requires_a_destination_that_accepts_canonical_identities(tmp_path, monkeypatch):
    bundle = tmp_path / "shareable"
    charon.export_bundle([{"id": "mem_sample", "content": "body", "category": "facts"}], bundle, mode="shareable")
    submitted = []

    def older_destination(request, timeout=None):
        body = json.loads(request.data)
        submitted.append(body)
        if not body["mpf_version"].startswith(("0.1.", "0.2.")):
            raise urllib.error.HTTPError(request.full_url, 415, "Unsupported MPF version", {}, io.BytesIO(b""))
        return io.BytesIO(b'{"imported": 1}')

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", older_destination)
    assert _run("mif", "--source", str(bundle)) == 1
    (request,) = submitted
    assert list(request["public_aliases"]) == [request["records"][0]["id"]]


def _bundle(tmp_path, *, vault_flags: bool):
    rows = [
        {"id": "mem_open", "content": "open text", "category": "facts", "namespace": "work", "owner_id": "alice"},
        {"id": "mem_vault", "content": "kept private", "category": "facts", "namespace": "vault", "owner_id": "alice"},
    ]
    out = tmp_path / ("bundle-flags" if vault_flags else "bundle-plain")
    charon.export_bundle(rows, out, redact_vault=not vault_flags, mode="full", include_secrets=vault_flags)
    return out


def test_mif_import_leaves_vault_concepts_out_by_default(tmp_path, calls, capsys):
    bundle = _bundle(tmp_path, vault_flags=True)
    assert _run("mif", "--source", str(bundle)) == 0
    assert [(call["path"], call["query"]) for call in calls] == [("/v1/import", "")]
    assert [record["id"] for record in calls[0]["body"]["records"]] == ["mem_open"]
    assert "1 vault concept(s) left out" in capsys.readouterr().out


def test_mif_vault_restore_needs_flag_trusted_mode_and_manifest_consent(tmp_path, calls):
    flagged = _bundle(tmp_path, vault_flags=True)
    plain = _bundle(tmp_path, vault_flags=False)

    def _ids(*argv, status=0):
        calls.clear()
        assert _run("mif", "--source", *argv) == status
        return sorted(record["id"] for call in calls for record in call["body"].get("records", []))

    # A requested vault restore that leaves records out exits nonzero.
    assert _ids(str(flagged), "--restore-vault", status=1) == ["mem_open"]
    assert _ids(str(flagged), "--preserve-metadata") == ["mem_open"]
    assert _ids(str(plain), "--preserve-metadata", "--restore-vault", status=1) == ["mem_open"]
    assert _ids(str(flagged), "--preserve-metadata", "--restore-vault") == ["mem_open", "mem_vault"]
    assert calls[0]["query"] == "preserve_owner=true"
