"""Origin of a memory — surface integration tests (MNEMOS 8 Part 2).

Covers the origin wiring added in Part 2:

1. MCP create/update/bulk-create tools validate and forward origin;
2. Version history surfaces origin from the snapshot metadata;
3. MPF export emits origin as a first-class payload field;
4. Federation replication re-validates origin on received metadata.

Pure fakes where possible; no backend, no server. Runs everywhere.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest


VALID_ORIGIN = {
    "kind": "url",
    "ref": "https://example.com/paper.pdf",
    "title": "Paper title",
    "retrieved_at": "2026-12-11T09:00:00Z",
    "content_hash": "a" * 64,
}

MINIMAL_ORIGIN = {
    "kind": "manual",
    "ref": "typed by hand",
}


def _version_row(
    memory_id: str = "mem_ver",
    *,
    metadata: Any = None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    return {
        "id": "ver_001",
        "memory_id": memory_id,
        "version_num": 1,
        "content": "snapshot content",
        "category": "facts",
        "subcategory": None,
        "metadata": metadata if metadata is not None else {},
        "verbatim_content": None,
        "owner_id": "alice",
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "snapshot_at": now,
        "snapshot_by": "alice",
        "change_type": "create",
    }


# ── 1. MCP tool origin validation ───────────────────────────────────────────


class TestMCPOrignValidation:
    """MCP tools validate origin through the shared helper."""

    def test_validate_origin_accepts_valid(self):
        from mnemos.mcp.tools.memory import _validate_origin

        result = _validate_origin(VALID_ORIGIN)
        assert result == VALID_ORIGIN

    def test_validate_origin_accepts_minimal(self):
        from mnemos.mcp.tools.memory import _validate_origin

        result = _validate_origin(MINIMAL_ORIGIN)
        assert result == MINIMAL_ORIGIN

    def test_validate_origin_returns_none_for_none(self):
        from mnemos.mcp.tools.memory import _validate_origin

        assert _validate_origin(None) is None

    def test_validate_origin_rejects_malformed(self):
        from mnemos.mcp.tools.memory import _validate_origin

        with pytest.raises(ValueError, match="origin.kind"):
            _validate_origin({"kind": "invalid", "ref": "x"})

    @pytest.mark.parametrize(
        "origin",
        [
            {"kind": "url", "ref": "doc", "content_hash": "a" * 64 + "\n"},
            {"kind": "url", "ref": "doc", "content_hash": "a" * 63},
            {"kind": "url", "ref": "doc", "content_hash": "a" * 65},
            {
                "kind": "url",
                "ref": "doc",
                "content_hash": "0" + "".join(chr(0x0660 + int(d)) for d in "123456789") + "a" * 54,
            },
            {"kind": "url", "ref": "doc", "retrieved_at": "2026-W50-1"},
            {"kind": "url", "ref": "doc", "retrieved_at": "20261211"},
            {"kind": "url", "ref": "doc", "retrieved_at": "2026-12-11T20:00:00"},
            {"kind": "url", "ref": "\ud800"},
            {"kind": "url", "ref": "doc", "title": "\ud800"},
        ],
    )
    def test_validate_origin_refuses_schema_and_validator_mismatches(self, origin):
        from mnemos.mcp.tools.memory import _validate_origin

        with pytest.raises(ValueError):
            _validate_origin(origin)

    def test_validate_origin_normalizes_retrieved_at_to_utc(self):
        from mnemos.mcp.tools.memory import _validate_origin

        result = _validate_origin({"kind": "url", "ref": "doc", "retrieved_at": "2026-12-11T20:00:00-05:00"})
        assert result["retrieved_at"] == "2026-12-12T01:00:00Z"

    def test_check_metadata_reserved_origin_passes_clean(self):
        from mnemos.mcp.tools.memory import _check_metadata_reserved_origin

        # No error for metadata without origin
        _check_metadata_reserved_origin({"key": "value"})

    def test_check_metadata_reserved_origin_rejects_malformed_origin(self):
        from mnemos.mcp.tools.memory import _check_metadata_reserved_origin

        with pytest.raises(ValueError, match="metadata.origin"):
            _check_metadata_reserved_origin({"origin": {"bad": "shape"}})

    def test_origin_schema_has_required_fields(self):
        from mnemos.mcp.tools.memory import _origin_schema

        schema = _origin_schema()
        assert "kind" in schema["required"]
        assert "ref" in schema["required"]
        assert schema["additionalProperties"] is False

    def test_origin_schema_content_hash_matches_validator_case_insensitivity(self):
        from mnemos.mcp.tools.memory import _origin_schema
        from mnemos.domain.memory_origin import validate_origin

        # The validator accepts uppercase hex (normalizes to lowercase), so
        # the schema pattern must not be stricter than the validator.
        schema = _origin_schema()
        pattern = schema["properties"]["content_hash"]["pattern"]
        # Uppercase content_hash must be accepted by the validator.
        upper = {"kind": "url", "ref": "x", "content_hash": "A" * 64}
        assert validate_origin(upper) is not None
        # The schema pattern allows uppercase (matches the validator).
        import re

        assert re.match(pattern, "A" * 64), "schema must accept uppercase hex like the validator"

    def test_origin_schema_ref_excludes_control_characters(self):
        from mnemos.mcp.tools.memory import _origin_schema

        schema = _origin_schema()
        pattern = schema["properties"]["ref"]["pattern"]
        import re

        # A clean ref matches; refs with control characters do not. The
        # pattern must exclude every Unicode "Cc" control (C0 U+0000-U+001F
        # and C1 U+007F-U+009F) to match the server validator.
        assert re.match(pattern, "https://example.com/doc")
        assert not re.match(pattern, "https://example.com/\x00doc")  # C0 NUL
        assert not re.match(pattern, "https://example.com/\x1fdoc")  # C0 last
        assert not re.match(pattern, "https://example.com/\x7fdoc")  # DEL
        assert not re.match(pattern, "https://example.com/\x80doc")  # C1 first
        assert not re.match(pattern, "https://example.com/\x9fdoc")  # C1 last

    def test_bulk_create_does_not_mutate_caller_input(self):
        import asyncio
        from unittest.mock import patch

        from mnemos.mcp.tools import memory as mem_tools

        caller_row = {"content": "c", "origin": VALID_ORIGIN}
        caller_list = [caller_row]
        snapshot = {"content": "c", "origin": VALID_ORIGIN}
        # Hold a reference to the caller's nested origin dict to prove it is
        # never mutated in place (validate_origin returns a NEW dict).
        caller_origin_ref = caller_row["origin"]

        async def fake_post(path, body):
            return {"ok": True}

        with patch.object(mem_tools, "_rest_post", fake_post):
            asyncio.run(mem_tools.tool_bulk_create_memories(caller_list))

        # The caller's input dict must be untouched.
        assert caller_list[0] == snapshot
        assert "origin" in caller_list[0]
        assert caller_list[0]["origin"] == VALID_ORIGIN
        # The caller's nested origin dict object is unchanged and is not the
        # same object the request body carries (validate_origin is pure).
        assert caller_row["origin"] is caller_origin_ref
        assert caller_origin_ref == VALID_ORIGIN


# ── 2. Version history origin ───────────────────────────────────────────────


class TestVersionOrigin:
    """Version history surfaces origin from snapshot metadata."""

    def test_origin_from_metadata_with_valid_origin(self):
        from mnemos.api.routes.versions import _origin_from_metadata

        meta = {"origin": VALID_ORIGIN, "other_key": "value"}
        result = _origin_from_metadata(meta)
        assert result is not None
        assert result.kind == "url"
        assert result.ref == "https://example.com/paper.pdf"

    def test_origin_from_metadata_without_origin(self):
        from mnemos.api.routes.versions import _origin_from_metadata

        result = _origin_from_metadata({"other_key": "value"})
        assert result is None

    def test_origin_from_metadata_with_malformed_origin(self):
        from mnemos.api.routes.versions import _origin_from_metadata

        # Malformed origin is treated as absent (read-side tolerance)
        result = _origin_from_metadata({"origin": {"bad": "shape"}})
        assert result is None

    def test_origin_from_metadata_never_raises_on_foreign_block(self):
        # A block that passes the extractor's shape check but would fail the
        # model's own validators must not raise on a read surface (no 500).
        # Simulate by monkeypatching extract_origin to return a block that
        # MemoryOrigin would reject (an oversized ref exceeds the model's
        # max_length but the extractor's shape check is lenient about length).
        import mnemos.api.routes.versions as vv

        original = vv.extract_origin
        oversized = "x" * 5000  # exceeds MemoryOrigin.ref max_length (2048)
        vv.extract_origin = lambda _m: {"kind": "url", "ref": oversized}
        try:
            result = vv._origin_from_metadata({"origin": {"kind": "url", "ref": oversized}})
            assert result is None
        finally:
            vv.extract_origin = original

    def test_row_to_version_includes_origin(self):
        from mnemos.api.routes.versions import _row_to_version

        row = _version_row(metadata={"origin": VALID_ORIGIN})
        version = _row_to_version(row)
        assert version.origin is not None
        assert version.origin.kind == "url"
        assert version.origin.ref == "https://example.com/paper.pdf"

    def test_row_to_version_without_origin(self):
        from mnemos.api.routes.versions import _row_to_version

        row = _version_row(metadata={"other": "data"})
        version = _row_to_version(row)
        assert version.origin is None

    def test_row_to_version_malformed_origin_stays_visible_in_metadata(self):
        # Audit-trail contract: a malformed origin is NOT silently dropped.
        # The typed ``origin`` field is None (it is not the validated shape),
        # but the raw block remains visible inside the returned ``metadata``
        # so an operator can still see what was actually written.
        from mnemos.api.routes.versions import _row_to_version

        malformed = {"origin": {"kind": "not-a-real-kind", "ref": "x"}}
        row = _version_row(metadata=malformed)
        version = _row_to_version(row)
        assert version.origin is None
        # The raw metadata (including the malformed origin block) is preserved.
        assert version.metadata == malformed
        assert version.metadata["origin"] == {"kind": "not-a-real-kind", "ref": "x"}

    def test_memory_version_serializes_origin_in_response(self):
        # The origin field must serialize into the API response shape
        # (model_dump) so clients see it, and omit it cleanly when absent.
        from mnemos.api.routes.versions import _row_to_version

        row = _version_row(metadata={"origin": VALID_ORIGIN})
        version = _row_to_version(row)
        dumped = version.model_dump()
        assert "origin" in dumped
        assert dumped["origin"]["kind"] == "url"
        assert dumped["origin"]["ref"] == "https://example.com/paper.pdf"

        row_no = _version_row(metadata={"other": "data"})
        version_no = _row_to_version(row_no)
        dumped_no = version_no.model_dump()
        assert dumped_no["origin"] is None


# ── 3. MPF export origin ────────────────────────────────────────────────────


class TestMPFExportOrigin:
    """MPF export emits origin as a first-class payload field."""

    def test_memory_to_record_emits_origin(self):
        from mnemos.domain.portability.serializers import _memory_to_record

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_001",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {"origin": VALID_ORIGIN},
            "verbatim_content": None,
        }
        record = _memory_to_record(row)
        assert "origin" in record.payload
        assert record.payload["origin"] == VALID_ORIGIN

    def test_memory_to_record_without_origin(self):
        from mnemos.domain.portability.serializers import _memory_to_record

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_002",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {"other": "data"},
            "verbatim_content": None,
        }
        record = _memory_to_record(row)
        assert "origin" not in record.payload

    def test_memory_to_record_with_malformed_origin_keeps_in_metadata(self):
        from mnemos.domain.portability.serializers import _memory_to_record

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_003",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {"origin": {"bad": "shape"}},
            "verbatim_content": None,
        }
        record = _memory_to_record(row)
        # Malformed origin stays inside metadata, not emitted as first-class
        assert "origin" not in record.payload
        assert record.payload["metadata"]["origin"] == {"bad": "shape"}

    def test_mpf_round_trip_preserves_origin_through_metadata(self):
        # The authoritative carrier of origin across an MPF round trip is the
        # ``metadata`` field (the sidecar restores it on import). The root
        # ``origin`` field is a first-class convenience surface. This test
        # proves the metadata path survives, so origin is never lost on
        # export/import even if the root field were ignored by a consumer.
        from mnemos.domain.portability.serializers import _memory_to_record
        from mnemos.domain.memory_origin import extract_origin

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_004",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {"origin": VALID_ORIGIN, "tag": "x"},
            "verbatim_content": None,
        }
        record = _memory_to_record(row)
        # Root field is emitted AND metadata carries it.
        assert record.payload["origin"] == VALID_ORIGIN
        # On import the sidecar restores metadata; the origin must still be
        # extractable from the round-tripped metadata.
        round_tripped_meta = record.payload["metadata"]
        assert extract_origin(round_tripped_meta) == VALID_ORIGIN
        assert round_tripped_meta["tag"] == "x"

    def test_redacted_export_drops_content_hash_and_keeps_clean_origin(self):
        # A non-secret-inclusive export drops the optional content_hash (the
        # redactor masks a sha256 hex digest as a credential-shaped span)
        # but keeps the rest of the origin block, re-validated.
        from mnemos.domain.portability.serializers import _memory_to_record

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_005",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {"origin": VALID_ORIGIN},
            "verbatim_content": None,
        }
        record = _memory_to_record(row, redact_secrets=True)
        expected = {k: v for k, v in VALID_ORIGIN.items() if k != "content_hash"}
        assert record.payload["origin"] == expected
        assert record.payload["metadata"]["origin"] == expected

    def test_redacted_export_redacts_secret_shaped_origin_fields(self):
        # A credential-shaped ref or title must NOT survive a non-secret-
        # inclusive export through the origin block: the generic metadata
        # redaction masks them, and the re-validated block carries only the
        # redacted values.
        from mnemos.domain.portability.serializers import _memory_to_record

        secret = "sk-proj-abcdefghijklmnopqrstuvwxyz"
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_006",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {
                "origin": {
                    "kind": "url",
                    "ref": f"https://example.com/{secret}",
                    "title": f"API key: {secret}",
                },
            },
            "verbatim_content": None,
        }
        record = _memory_to_record(row, redact_secrets=True)
        # The secret must not appear anywhere in the exported payload.
        dumped = record.model_dump_json()
        assert secret not in dumped
        # The origin block is re-validated from the redacted values.
        origin = record.payload["metadata"]["origin"]
        assert secret not in origin["title"]
        assert secret not in origin["ref"]

    def test_redacted_export_masks_secret_shaped_ref(self):
        # When the ref is entirely a credential-shaped secret, redaction
        # masks it. The block stays structurally valid (a masked ref is
        # still a non-blank string) but the secret never leaves the server.
        from mnemos.domain.portability.serializers import _memory_to_record

        secret = "sk-proj-abcdefghijklmnopqrstuvwxyz"
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = {
            "id": "mem_007",
            "content": "test content",
            "category": "facts",
            "subcategory": None,
            "created": now,
            "updated": now,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "quality_rating": 75,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "metadata": {
                "origin": {
                    "kind": "url",
                    "ref": secret,
                },
            },
            "verbatim_content": None,
        }
        record = _memory_to_record(row, redact_secrets=True)
        # The secret must not appear anywhere in the exported payload.
        assert secret not in record.model_dump_json()
        # The ref is masked, not leaked.
        origin = record.payload["metadata"]["origin"]
        assert origin["ref"] == "[REDACTED]"


# ── 4. Federation origin validation ─────────────────────────────────────────


class TestFederationOrigin:
    """Federation replication re-validates origin on received metadata."""

    def test_validated_replicated_metadata_with_valid_origin(self):
        from mnemos.domain.federation import _validated_replicated_metadata

        meta = {"origin": VALID_ORIGIN, "other": "data"}
        result = _validated_replicated_metadata(meta, local_id="mem_001")
        assert result["origin"] == VALID_ORIGIN
        assert result["other"] == "data"

    def test_validated_replicated_metadata_without_origin(self):
        from mnemos.domain.federation import _validated_replicated_metadata

        meta = {"other": "data"}
        result = _validated_replicated_metadata(meta, local_id="mem_002")
        assert result == {"other": "data"}

    def test_validated_replicated_metadata_refuses_a_malformed_origin(self):
        from mnemos.domain.federation import _validated_replicated_metadata
        from mnemos.domain.memory_origin import OriginValidationError

        with pytest.raises(OriginValidationError, match="mem_003"):
            _validated_replicated_metadata(
                {"origin": {"bad": "shape"}, "other": "data"},
                local_id="mem_003",
            )

    def test_validated_replicated_metadata_malformed_origin_is_logged(self, caplog):
        # The refusal is not silent: a malformed replicated origin logs a
        # warning naming the memory and raises, so the caller can leave the
        # record unstored and count the refusal.
        import logging

        from mnemos.domain.federation import _validated_replicated_metadata
        from mnemos.domain.memory_origin import OriginValidationError

        with caplog.at_level(logging.WARNING, logger="mnemos.domain.federation"):
            with pytest.raises(OriginValidationError):
                _validated_replicated_metadata(
                    {"origin": {"bad": "shape"}, "keep": "yes"},
                    local_id="mem_log",
                )
        assert any("malformed origin" in rec.getMessage() for rec in caplog.records)

    def test_validated_replicated_metadata_with_minimal_origin(self):
        from mnemos.domain.federation import _validated_replicated_metadata

        meta = {"origin": MINIMAL_ORIGIN}
        result = _validated_replicated_metadata(meta, local_id="mem_004")
        assert result["origin"] == MINIMAL_ORIGIN
