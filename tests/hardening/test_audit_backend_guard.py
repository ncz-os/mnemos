"""Review guards for the audit backend resolver (HIGH/MEDIUM findings)."""

from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from mnemos.api.audit_lineage import audit_chain_repo_or_503, checked_audit_backend


def test_checked_audit_backend_rejects_none_chain_repository():
    """A backend that advertises audit but returns None must 503, never reach callers."""
    backend = SimpleNamespace(capabilities={"audit"}, audit_chain=None)
    with pytest.raises(HTTPException) as caught:
        checked_audit_backend(backend)
    assert caught.value.status_code == 503
    assert caught.value.detail == "backend has no audit_chain repository"


def test_checked_audit_backend_accepts_live_repository():
    repo = object()
    backend = SimpleNamespace(capabilities={"audit"}, audit_chain=repo)
    assert checked_audit_backend(backend) is backend
    assert audit_chain_repo_or_503(backend) is repo


def test_checked_audit_backend_rejects_missing_attribute():
    backend = SimpleNamespace(capabilities={"audit"})
    with pytest.raises(HTTPException) as caught:
        checked_audit_backend(backend)
    assert caught.value.status_code == 503
