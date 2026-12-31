"""A deletion record's source reads as the same list on every path."""

from __future__ import annotations

import json

import pytest

from mnemos.domain.portability.serializers import _deletion_log_to_entry
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE, deletion_source_entries, rollback_source
from mnemos.portability import bundle_state

RUN = "run-1"
CANONICAL = ["morpheus.rollback", RUN, VAULT_DELETION_SOURCE]


@pytest.mark.parametrize(
    "stored",
    [
        f"morpheus.rollback,{RUN},{VAULT_DELETION_SOURCE}",
        [f"morpheus.rollback,{RUN},{VAULT_DELETION_SOURCE}"],
        json.dumps([f"morpheus.rollback,{RUN},{VAULT_DELETION_SOURCE}"]),
        rollback_source(RUN, True),
        json.dumps(rollback_source(RUN, True)),
        list(CANONICAL),
        json.dumps(CANONICAL),
    ],
)
def test_every_stored_form_reads_as_one_list(stored):
    assert deletion_source_entries(stored) == CANONICAL


def test_other_entries_are_kept_and_empty_reads_empty():
    assert deletion_source_entries(["api", "a, b"]) == ["api", "a, b"]
    assert deletion_source_entries(rollback_source(RUN, False)) == ["morpheus.rollback", RUN]
    assert deletion_source_entries(None) == [] and deletion_source_entries("") == []


def test_excess_nesting_is_refused_before_decoding(monkeypatch):
    from mnemos.core.secret_detection import is_vault_designated

    def unexpected_decode(*args, **kwargs):
        pytest.fail("decoder called on deeply nested input")

    deep = "[" * 1500 + "%s" + "]" * 1500
    with monkeypatch.context() as patch:
        patch.setattr(json, "loads", unexpected_decode)
        assert is_vault_designated({"metadata": deep % r'{"secret_\u0076aulted":true}'})
        assert not is_vault_designated({"metadata": deep % "0"})
        assert VAULT_DELETION_SOURCE in deletion_source_entries(deep % r'"mnemos:\u0076ault-designated"')
        assert VAULT_DELETION_SOURCE not in deletion_source_entries(deep % "0")


def test_decoder_recursion_preserves_vault_markers(monkeypatch):
    from mnemos.core.secret_detection import is_vault_designated

    def unreadable(*args, **kwargs):
        raise RecursionError

    with monkeypatch.context() as patch:
        patch.setattr(json, "loads", unreadable)
        assert is_vault_designated({"metadata": '{"secret_vaulted":true}'})
        assert VAULT_DELETION_SOURCE in deletion_source_entries(json.dumps(CANONICAL))


def test_quoted_brackets_do_not_contribute_to_nesting():
    from mnemos.core.secret_detection import is_vault_designated

    value = '"[' * 1500
    assert deletion_source_entries(json.dumps([value])) == [value]
    assert not is_vault_designated({"metadata": json.dumps({"text": value, "secret_vaulted": False})})


def _row(source):
    return {
        "id": "d1",
        "memory_id": "mem_1",
        "executed_at": "2026-12-01T00:00:00+00:00",
        "requested_at": "2026-12-01T00:00:00+00:00",
        "request_kind": "admin_purge",
        "owner_id": "alice",
        "namespace": "work",
        "source": source,
    }


def test_exports_state_the_designation_as_its_own_entry():
    stored = f"morpheus.rollback,{RUN},{VAULT_DELETION_SOURCE}"
    assert bundle_state.tombstone_record(_row(stored), "full")["source"] == CANONICAL
    entry = _deletion_log_to_entry(_row(stored), mpf_version="0.2.0", redact_secrets=True)
    assert json.dumps(CANONICAL) in json.dumps(entry, default=str)
