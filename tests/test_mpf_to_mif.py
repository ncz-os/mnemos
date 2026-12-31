"""Tests for the offline MPF → MIF 1.5 migration tool.

Covers both input shapes (single-envelope JSON and JSONL), the
CHARON-surface refusal guard (envelope sidecars, v0.2 record fields, and
the JSONL sidecar trailer) with its ``--drop-unsupported-sidecars``
opt-in, vault redaction on/off, the record→memory flattening helper,
and the CLI exit paths. Hermetic: ``tmp_path`` files only, no server.
"""

from __future__ import annotations

import json

import pytest

from mnemos.portability import charon as mif_charon
from mnemos.tools import mpf_to_mif

_VAULT_SECRET = "vault-secret-value"


def _mpf_envelope():
    return {
        "mpf_version": "0.1.1",
        "records": [
            {
                "kind": "memory",
                "id": "mem_a",
                "payload": {
                    "content": "MNEMOS adopts MIF.",
                    "category": "decisions",
                    "namespace": "default",
                    "created": "2026-06-28T20:00:00+00:00",
                },
            },
            {
                "kind": "memory",
                "id": "mem_b",
                "payload": {
                    "content": "Restart the gateway.",
                    "category": "rules",
                    "namespace": "default",
                    "created": "2026-06-28T20:01:00+00:00",
                    "mif_type": "procedural",
                },
            },
            {"kind": "kg_triple", "id": "t1", "payload": {"s": "x"}},  # non-memory ignored
        ],
    }


def _write_envelope(tmp_path, envelope, name="memories.json"):
    src = tmp_path / name
    src.write_text(json.dumps(envelope), encoding="utf-8")
    return src


def test_convert_envelope_to_bundle(tmp_path):
    src = _write_envelope(tmp_path, _mpf_envelope())
    out = tmp_path / "bundle"

    manifest = mpf_to_mif.convert(str(src), str(out))
    assert manifest["count"] == 2  # the kg_triple record is skipped
    assert manifest["mif_version"] == "1.5.0"

    # The migrated bundle imports back to the same memories.
    back = {m["content"]: m for m in mif_charon.import_bundle(out)}
    assert set(back) == {"MNEMOS adopts MIF.", "Restart the gateway."}
    assert back["Restart the gateway."]["mif_type"] == "procedural"


def test_convert_jsonl_with_sidecar_trailer(tmp_path):
    env = _mpf_envelope()
    src = tmp_path / "memories.jsonl"
    lines = [json.dumps(r) for r in env["records"]]
    lines.append(json.dumps({"mpf_sidecars": True, "kg_triples": [{"s": "x"}]}))  # trailer ignored
    src.write_text("\n".join(lines), encoding="utf-8")
    out = tmp_path / "bundle"

    # By default, an input that carries unsupported CHARON sidecars is
    # refused — the trailer would silently drop kg_triples, which is
    # data loss. Operators must opt in via --drop-unsupported-sidecars
    # (the new flag added in the fix).
    with pytest.raises(RuntimeError, match="kg_triples"):
        mpf_to_mif.convert(str(src), str(out))

    # Opt-in: conversion proceeds with sidecars dropped.
    manifest = mpf_to_mif.convert(str(src), str(out), drop_unsupported_sidecars=True)
    assert manifest["count"] == 2


def test_cli_main(tmp_path, capsys):
    src = _write_envelope(tmp_path, _mpf_envelope())
    out = tmp_path / "bundle"
    mpf_to_mif.main(["--file", str(src), "--out", str(out)])
    assert "MIF 1.5.0 bundle" in capsys.readouterr().out
    assert (out / "mif-manifest.json").is_file()


def test_convert_envelope_with_top_level_sidecars_refused(tmp_path):
    env = _mpf_envelope()
    env["relations"] = [{"s": "a", "p": "b", "o": "c"}]
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    with pytest.raises(RuntimeError, match="relations"):
        mpf_to_mif.convert(str(src), str(out))

    manifest = mpf_to_mif.convert(str(src), str(out), drop_unsupported_sidecars=True)
    assert manifest["count"] == 2


def test_convert_envelope_with_v02_record_field_refused(tmp_path):
    env = _mpf_envelope()
    env["records"][0]["provenance"] = {"agent": "tester"}
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    with pytest.raises(RuntimeError, match="provenance"):
        mpf_to_mif.convert(str(src), str(out))

    manifest = mpf_to_mif.convert(str(src), str(out), drop_unsupported_sidecars=True)
    assert manifest["count"] == 2


def test_convert_envelope_empty_sidecars_allowed(tmp_path):
    env = _mpf_envelope()
    env["kg_triples"] = []
    env["relations"] = []
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    # Empty sidecar arrays carry nothing, so there is no loss to refuse.
    manifest = mpf_to_mif.convert(str(src), str(out))
    assert manifest["count"] == 2


@pytest.mark.parametrize("jsonl", [False, True])
def test_distinct_verbatim_content_requires_loss_authorization(tmp_path, jsonl):
    envelope = _mpf_envelope()
    envelope["records"][0]["payload"]["verbatim_content"] = "NCZ MNEMOS adopts the Memory Interchange Format."
    if jsonl:
        src = tmp_path / "memories.jsonl"
        src.write_text("".join(json.dumps(record) + "\n" for record in envelope["records"]), encoding="utf-8")
    else:
        src = _write_envelope(tmp_path, envelope)
    out = tmp_path / "bundle"
    with pytest.raises(RuntimeError, match="distinct verbatim_content"):
        mpf_to_mif.convert(str(src), str(out))
    assert not out.exists()
    assert mpf_to_mif.convert(str(src), str(out), drop_unsupported_sidecars=True)["count"] == 2


def test_convert_jsonl_skips_blank_lines_and_non_memory(tmp_path):
    env = _mpf_envelope()
    src = tmp_path / "memories.jsonl"
    lines = ["", "   "]
    for rec in env["records"]:
        lines.append(json.dumps(rec))
        lines.append("")
    src.write_text("\n".join(lines), encoding="utf-8")
    out = tmp_path / "bundle"

    manifest = mpf_to_mif.convert(str(src), str(out))
    assert manifest["count"] == 2


def test_record_id_defaults_into_payload(tmp_path):
    env = {
        "mpf_version": "0.1.1",
        "records": [
            {
                "kind": "memory",
                "id": "mem_noid",
                "payload": {
                    "content": "Payload without its own id.",
                    "category": "facts",
                    "namespace": "default",
                },
            },
        ],
    }
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    manifest = mpf_to_mif.convert(str(src), str(out))
    assert manifest["count"] == 1
    back = mif_charon.import_bundle(out)
    assert back[0]["id"] == "mem_noid"


def test_vault_memory_redacted_by_default(tmp_path):
    env = {
        "mpf_version": "0.1.1",
        "records": [
            {
                "kind": "memory",
                "id": "mem_vault",
                "payload": {
                    "content": _VAULT_SECRET,
                    "category": "facts",
                    "namespace": "vault",
                },
            },
        ],
    }
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    manifest = mpf_to_mif.convert(str(src), str(out))
    assert manifest["count"] == 1
    back = mif_charon.import_bundle(out)
    assert back[0]["content"] == "[CONTENT ENCRYPTED]"
    for concept_file in out.rglob("*.md"):
        assert _VAULT_SECRET not in concept_file.read_text(encoding="utf-8")


def test_convert_with_redact_vault_false_preserves_secret(tmp_path):
    env = {
        "mpf_version": "0.1.1",
        "records": [
            {
                "kind": "memory",
                "id": "mem_vault",
                "payload": {
                    "content": _VAULT_SECRET,
                    "category": "facts",
                    "namespace": "vault",
                },
            },
        ],
    }
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    manifest = mpf_to_mif.convert(str(src), str(out), redact_vault=False)
    assert manifest["count"] == 1
    back = mif_charon.import_bundle(out)
    assert back[0]["content"] == _VAULT_SECRET


def test_cli_refusal_exits_2(tmp_path, capsys):
    env = _mpf_envelope()
    env["relations"] = [{"s": "a", "p": "b", "o": "c"}]
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    with pytest.raises(SystemExit) as exc_info:
        mpf_to_mif.main(["--file", str(src), "--out", str(out)])
    assert exc_info.value.code == 2
    captured = capsys.readouterr()
    assert "ERROR" in captured.err
    assert "relations" in captured.err


def test_cli_drop_unsupported_sidecars_flag(tmp_path, capsys):
    env = _mpf_envelope()
    env["relations"] = [{"s": "a", "p": "b", "o": "c"}]
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    mpf_to_mif.main(["--file", str(src), "--out", str(out), "--drop-unsupported-sidecars"])
    assert "MIF 1.5.0 bundle" in capsys.readouterr().out
    assert (out / "mif-manifest.json").is_file()


def test_cli_include_vault_flag(tmp_path):
    env = {
        "mpf_version": "0.1.1",
        "records": [
            {
                "kind": "memory",
                "id": "mem_vault",
                "payload": {
                    "content": _VAULT_SECRET,
                    "category": "facts",
                    "namespace": "vault",
                },
            },
        ],
    }
    src = _write_envelope(tmp_path, env)
    out = tmp_path / "bundle"

    mpf_to_mif.main(["--file", str(src), "--out", str(out), "--include-vault"])
    back = mif_charon.import_bundle(out)
    assert back[0]["content"] == _VAULT_SECRET


def test_memory_from_record_filters_non_memory():
    assert mpf_to_mif._memory_from_record({"kind": "kg_triple", "id": "t1"}) is None
    assert mpf_to_mif._memory_from_record({"kind": "memory", "id": "m1", "payload": {"content": "x"}}) == {
        "content": "x",
        "id": "m1",
    }
    # A missing payload still yields a row carrying the record id.
    assert mpf_to_mif._memory_from_record({"kind": "memory", "id": "m2"}) == {"id": "m2"}


def test_memory_from_record_keeps_docstring():
    # The kind=='memory' contract is documented on the helper itself.
    assert mpf_to_mif._memory_from_record.__doc__


def test_convert_same_file_twice_is_stable(tmp_path):
    src = _write_envelope(tmp_path, _mpf_envelope())

    first = mpf_to_mif.convert(str(src), str(tmp_path / "bundle1"))
    second = mpf_to_mif.convert(str(src), str(tmp_path / "bundle2"))
    assert (first["count"], second["count"]) == (2, 2)
