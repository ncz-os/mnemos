"""A default MPF export redacts the free-text fields of carried restore state."""

from __future__ import annotations

import json

import pytest

from mnemos.domain.portability.serializers import _memory_to_record

TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3
RUN_ID = "0b0e7d5c-58a1-4e0c-9f0e-2f6f3c1f9a10"


def _row(**state):
    return {
        "id": "mem_1",
        "content": "plain text",
        "category": "facts",
        "owner_id": "alice",
        "namespace": "work",
        "metadata": {},
        "created": "2026-12-01T00:00:00+00:00",
        "updated": "2026-12-01T00:00:00+00:00",
        "federation_source": state.get("federation_source"),
        "morpheus_run_id": (state.get("derivation") or {}).get("morpheus_run_id"),
        "provenance": (state.get("derivation") or {}).get("provenance"),
        "restore_state": state,
    }


@pytest.mark.parametrize("version", ["0.1.1", "0.2.0"])
@pytest.mark.parametrize(
    "state",
    [
        {"federation_source": f"peer {TOKEN}"},
        {"derivation": {"provenance": "morpheus_local", "morpheus_run_id": TOKEN, "source_memory_ids": ["mem_0"]}},
        {"memory_tags": ["ok", TOKEN]},
    ],
)
def test_default_export_redacts_restore_state_text(version, state):
    record = _memory_to_record(_row(**state), mpf_version=version, redact_secrets=True)
    assert TOKEN not in json.dumps(record.model_dump(mode="json"), default=str)


def test_secret_inclusive_export_keeps_restore_state_text():
    record = _memory_to_record(_row(federation_source=f"peer {TOKEN}"), mpf_version="0.2.0", redact_secrets=False)
    assert record.payload["federation_source"] == f"peer {TOKEN}"


def test_ordinary_restore_state_is_unchanged_by_redaction():
    state = {
        "federation_source": "peer-east",
        "consolidated_into": "mem_9",
        "derivation": {"provenance": "morpheus_local", "morpheus_run_id": RUN_ID, "source_memory_ids": ["mem_0"]},
    }
    record = _memory_to_record(_row(**state), mpf_version="0.2.0", redact_secrets=True)
    assert {name: record.payload[name] for name in state} == state
    assert record.provenance["wasGeneratedBy"]["id"] == "federation:peer-east"
