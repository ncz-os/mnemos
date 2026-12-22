"""Audit payloads stay bounded without dropping sources silently."""

from __future__ import annotations

from mnemos.persistence import pinakes_compiled_audit as audit


def test_source_ids_are_all_kept_for_audit_chains() -> None:
    ids = [f"mem_{n}" for n in range(audit._SOURCE_ID_LIST_LIMIT + 44)]
    assert audit.validate_source_ids(ids + ids[:3], field="source_ids") == ids
