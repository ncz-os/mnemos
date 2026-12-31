"""Deletion records in a trusted restore are checked before anything is written."""

from __future__ import annotations

import io
import json
from types import SimpleNamespace
from unittest import mock

import pytest
from fastapi import HTTPException

from mnemos.domain.portability.import_ import _validate_import_request
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.tools.memory_import import BaseImporter

ROOT = SimpleNamespace(role="root", user_id="root", namespace="default")


def _envelope(entry):
    return MPFEnvelope(mpf_version="0.2.0", records=[], deletion_log=[entry])


@pytest.mark.parametrize(
    "entry",
    [
        {"id": "d1", "record_id": "mem_s"},
        {"id": "d1", "record_id": "mem_s", "deleted_at": "not a time"},
        {"id": "d1", "deleted_at": "2026-12-01T00:00:00+00:00"},
    ],
)
def test_incomplete_deletion_entry_refuses_the_envelope(entry):
    with pytest.raises(HTTPException) as caught:
        _validate_import_request(_envelope(entry), True, ROOT)
    assert caught.value.status_code == 422


def test_complete_deletion_entry_is_accepted():
    entry = {"id": "d1", "record_id": "mem_s", "deleted_at": "2026-12-01T00:00:00+00:00"}
    _validate_import_request(_envelope(entry), True, ROOT)


def test_split_restore_stops_when_a_deletion_record_is_not_applied():
    body = json.dumps({"imported": 0, "sidecars_failed": {"deletion_log": 1}}).encode()
    response = mock.MagicMock()
    response.__enter__.return_value = io.BytesIO(body)
    importer = SimpleNamespace(_reconcile=lambda _body: None)
    with mock.patch("urllib.request.urlopen", return_value=response):
        result = BaseImporter._post_envelope(importer, "http://127.0.0.1:1/v1/import", {}, {"deletion_log": [{}]}, 1)
    assert result == (0, 1, False)
