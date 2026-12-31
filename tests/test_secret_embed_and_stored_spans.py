"""F2/F2b tests (adversarial review 2026-06-28).

F2: embeddings are computed on span-redacted content, not raw, so secret
text never enters the vector index.

F2b: retrieval redaction prefers the spans recorded at ingest (stored in
row metadata) over recomputing classify() at retrieval, so a later
classifier relaxation cannot re-expose a secret caught at ingest.
"""

from __future__ import annotations

import base64
from types import SimpleNamespace

import pytest

from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.core.secret_detection import (
    _stored_spans,
    redact,
    redact_content,
    redact_field_with_stored,
    redact_transfer_field,
)
from mnemos.domain.models import row_to_memory


def test_content_redacted_for_embedding_uses_stored_spans():
    """F2: _content_redacted_for_embedding masks secret spans before embedding."""
    from mnemos.api.routes.memories import _content_redacted_for_embedding

    secret = "INFRASTRUCTURE CREDENTIALS: root pw is DenylistSelfTest@NotARealSecret1"
    classified = classify_persisted_text_fields(
        content=secret, namespace="default", classified_at="ingest",
    )
    redacted = _content_redacted_for_embedding(secret, classified)
    assert "DenylistSelfTest@NotARealSecret1" not in redacted
    assert "[REDACTED]" in redacted


def test_content_redacted_for_embedding_clean_passthrough():
    """F2: clean content (no spans) passes through unchanged for embedding."""
    from mnemos.api.routes.memories import _content_redacted_for_embedding

    clean = "API endpoint is https://api.example.com/v2/auth"
    classified = classify_persisted_text_fields(
        content=clean, namespace="default", classified_at="ingest",
    )
    assert _content_redacted_for_embedding(clean, classified) == clean


def test_redact_field_with_stored_prefers_stored_spans_over_recompute():
    """F2b: a span stored at ingest is masked even if recompute would miss it."""
    # "flibbertigibbet" is not a secret shape — recompute classify() finds nothing.
    content = "the magic word is flibbertigibbet and it is harmless"
    stored = {"secret_redact_fields": {"content": [(15, 37)]}}  # "word is flibbertigibbet"

    recompute = redact_content(content)  # no spans -> unchanged
    assert recompute == content

    via_stored = redact_field_with_stored(content, stored, "content")
    assert "flibbertigibbet" not in via_stored
    assert "[REDACTED]" in via_stored


def test_redact_field_with_stored_falls_back_to_recompute_without_metadata():
    """F2b: no stored spans -> fall back to recompute (redact-at-retrieval backstop)."""
    secret = "the github token is ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ1234567890"
    # No metadata -> recompute must still catch the high-confidence PAT prefix.
    masked = redact_field_with_stored(secret, None, "content")
    assert "ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ1234567890" not in masked
    assert "[REDACTED]" in masked


def test_redact_field_with_stored_legacy_secret_redact_spans():
    """F2b: legacy content-only secret_redact_spans (pre per-field map) still honored."""
    content = "token is hunter2-hunter2-hunter2"
    # A span that recompute would not flag but legacy metadata records.
    legacy = {"secret_redact_spans": [(9, 30)]}
    via_stored = redact_field_with_stored(content, legacy, "content")
    assert "hunter2" not in via_stored
    assert "[REDACTED]" in via_stored


@pytest.mark.parametrize("entry", [None, [1], [1, 2, 3], "12", {1: 2, 3: 4}, [True, 3]])
def test_validate_stored_span_entries(monkeypatch, entry):
    monkeypatch.setattr("mnemos.core.secret_detection.redact_content", lambda text: "recomputed")
    legacy = {"secret_redact_spans": [entry]}
    assert redact_field_with_stored("sample", legacy, "content") == "recomputed"
    fields = {"secret_redact_fields": {"content": [entry, [2, 4]]}}
    assert _stored_spans(fields, "content") == [(2, 4)]


def test_stored_spans_per_field():
    """F2b: _stored_spans resolves per-field from secret_redact_fields."""
    md = {
        "secret_redact_fields": {
            "content": [(0, 5)],
            "verbatim_content": [(10, 20)],
            "compressed_content": [(0, 3)],
        }
    }
    assert _stored_spans(md, "content") == [(0, 5)]
    assert _stored_spans(md, "verbatim_content") == [(10, 20)]
    assert _stored_spans(md, "compressed_content") == [(0, 3)]
    assert _stored_spans(md, "missing") == []


def test_row_to_memory_uses_stored_spans_for_redaction():
    """F2b: row_to_memory redacts content via stored spans, not recompute."""
    content = "the safe word is flibbertigibbet today"
    row = {
        "id": "mem_test",
        "content": content,
        "category": "rules",
        "created": "2026-06-28T00:00:00Z",
        "metadata": {"secret_redact_fields": {"content": [(15, 29)]}},
    }
    item = row_to_memory(row, redact_secrets=True)
    assert "flibbertigibbet" not in item.content
    assert "[REDACTED]" in item.content


@pytest.mark.asyncio
@pytest.mark.parametrize("encoded", [False, True])
async def test_search_and_federation_mask_text_when_recorded_coordinates_cannot_be_read(encoded):
    from mnemos.api.read_policy import _redacted_for_webhook
    from mnemos.domain.federation.native_bridge import pure_python_serialize_memory_rows
    from mnemos.domain.models import rows_to_memories
    from mnemos.persistence.embedding_models import embeddable_text

    raw = r'{"secret_redact_\u0066ields": {"content": [[0, 4]]}, "details": '
    metadata = raw + "[" * 101 + "0" + "]" * 101 + "}"
    row = {
        "id": "mem_test", "content": "book chapter", "verbatim_content": "book chapter", "category": "rules",
        "created": "2026-06-28T00:00:00Z", "metadata": metadata.encode("utf-16") if encoded else metadata,
    }
    for threshold in (0, 100_000):
        (item,) = await rows_to_memories([row], redact_secrets=True, thread_threshold_bytes=threshold)
        assert item.content == item.verbatim_content == "[REDACTED]"
        assert item.metadata is None
    wire = pure_python_serialize_memory_rows([row])
    assert b"[REDACTED]" in wire and b"book chapter" not in wire
    assert embeddable_text(row) == _redacted_for_webhook(row["content"], row["metadata"]) == "[REDACTED]"


@pytest.mark.parametrize("legacy_spans", [False, True])
def test_unreadable_metadata_masks_independent_text_fields(legacy_spans):
    nested = "[" * 101 + "0" + "]" * 101
    spans = '"secret_redact_spans": [[0, 4]], ' if legacy_spans else ""
    metadata = "{" + spans + '"details": ' + nested + "}"
    row = {"content": "book chapter", "verbatim_content": "an independent transcript", "metadata": metadata}
    for name in ("content", "verbatim_content"):
        assert redact_field_with_stored(row[name], metadata, name) == "[REDACTED]"
        assert redact_transfer_field(row, name) == "[REDACTED]"


def test_readable_legacy_coordinates_apply_only_to_content():
    metadata = '{"secret_redact_spans": [[0, 4]]}'
    assert redact_field_with_stored("book chapter", metadata, "content") == "[REDACTED] chapter"
    assert redact_field_with_stored("an independent transcript", metadata, "verbatim_content") == "an independent transcript"


# ── CROSS-01: complete private-key block redaction ──────────────────────
# A private-key block is only fully masked when the span runs from the
# opening fence through the matching closing fence (or the end of the text
# when the terminator is missing). A header-only span leaves the encoded
# body in the output. These regressions validate the complete-block
# contract on every sanitization path: recompute, stored spans (including
# legacy header-only spans recorded by an older classifier), retrieval,
# history, webhook and embedding. Payloads are synthetic key-shaped text
# generated at test time — no real key material is stored in the repo.


# ── redact() direct contract: Optional spans, None/empty content ────────
# CROSS-T01 round 2: redact() accepts spans: Sequence[Tuple[int, int]] | None
# (not Optional[List[...]]). None, an empty list, and an empty tuple all mean
# "no caller spans"; None/empty content returns "" without slicing.


def test_redact_none_content_returns_empty_string():
    """redact(None, ...) returns '' — no TypeError from slicing."""
    assert redact(None, None) == ""
    assert redact(None, [(0, 5)]) == ""


def test_redact_empty_content_returns_empty_string():
    """redact('', ...) returns '' — no TypeError from slicing."""
    assert redact("", None) == ""
    assert redact("", []) == ""


def test_redact_tuple_spans_are_accepted():
    """spans is a Sequence, not only a List: a tuple of spans works."""
    result = redact("hello world", spans=((0, 5),))
    assert result == "[REDACTED] world"


def test_redact_none_spans_without_private_key_returns_content():
    """spans=None on clean prose returns the content unchanged."""
    text = "no secrets here at all"
    assert redact(text, None) == text
    assert redact(text, []) == text
    assert redact(text, ()) == text


def test_redact_none_spans_still_supplements_private_key():
    """With spans=None the complete private-key block is still masked."""
    body = _pem_body()
    intro, outro = "Before.", "After."
    content = f"{intro}\n{_pem_block('', body)}\n{outro}"
    result = redact(content, None)
    _assert_block_masked(result, body, intro, outro)
    assert result == f"{intro}\n[REDACTED]\n{outro}"


def _pem_body(nbytes: int = 720) -> str:
    """Deterministic base64 body with a key-shaped alphabet mix."""
    raw = bytes((i * 37 + 11) % 256 for i in range(nbytes))
    return base64.b64encode(raw).decode()


def _pem_block(kind: str, body: str | None = None, *, terminator: bool = True) -> str:
    body = _pem_body() if body is None else body
    wrapped = "\n".join(body[i : i + 64] for i in range(0, len(body), 64))
    block = f"-----BEGIN {kind}PRIVATE KEY-----\n{wrapped}\n"
    if terminator:
        block += f"-----END {kind}PRIVATE KEY-----"
    return block


def _assert_block_masked(result: str, body: str, intro: str, outro: str) -> None:
    """No 20+ character body window survives in the result.

    Checks both the full result string (which may contain ``[REDACTED]``
    placeholders between lines) and each individual result line, so a
    masked header followed by an unmasked body line is caught regardless
    of whitespace layout.
    """
    compact_body = "".join(body.split())
    if len(compact_body) < 20:
        # Body too short for the 20-char rolling window: check every
        # substring so a short secret cannot leak undetected.
        for line in result.splitlines():
            for start in range(len(compact_body) + 1):
                assert compact_body[start:] not in line
        assert intro in result
        assert outro in result
        assert "[REDACTED]" in result
        return
    compact_result = "".join(result.split())
    for start in range(len(compact_body) - 19):
        window = compact_body[start : start + 20]
        assert window not in compact_result, (
            f"20-char body window leaked into result at offset {start}"
        )
        # Also check every result line independently so a masked header
        # does not hide a body line.
        for line in result.splitlines():
            compact_line = "".join(line.split())
            assert window not in compact_line
    assert intro in result
    assert outro in result
    assert "[REDACTED]" in result


def test_private_key_body_assertion_rejects_header_only_mask():
    """The block assertion catches a masked header with a visible body."""
    body = _pem_body()
    wrapped = "\n".join(body[i : i + 64] for i in range(0, len(body), 64))
    result = f"[REDACTED]\n{wrapped}"

    with pytest.raises(AssertionError):
        _assert_block_masked(result, body, "", "")


@pytest.mark.parametrize("kind", ["", "RSA ", "EC ", "OPENSSH ", "ENCRYPTED "])
def test_redact_content_masks_complete_private_key_block(kind):
    """PKCS8/RSA/EC (and OpenSSH/encrypted) blocks: fence-to-fence masking."""
    body = _pem_body()
    block = _pem_block(kind, body)
    intro, outro = "Deployment note: the service key follows.", "Rotate it quarterly."
    result = redact_content(f"{intro}\n{block}\n{outro}")
    _assert_block_masked(result, body, intro, outro)
    # Exactly one masked region — the block, not the surrounding prose.
    assert result == f"{intro}\n[REDACTED]\n{outro}"


def test_redact_content_masks_wrapped_multiple_private_key_blocks():
    """Line-wrapped bodies and several blocks in one text are all masked."""
    body_a, body_b = _pem_body(640), _pem_body(512)
    intro = "Key rotation runbook, step 1."
    middle = "The second key below signs the backup bundle."
    outro = "End of runbook."
    content = (
        f"{intro}\n{_pem_block('RSA ', body_a)}\n{middle}\n"
        f"{_pem_block('EC ', body_b)}\n{outro}"
    )
    result = redact_content(content)
    _assert_block_masked(result, body_a, intro, outro)
    _assert_block_masked(result, body_b, middle, outro)
    assert result == f"{intro}\n[REDACTED]\n{middle}\n[REDACTED]\n{outro}"


def test_redact_content_masks_private_key_block_missing_terminator():
    """A truncated block (no closing fence) is masked through end of text."""
    body = _pem_body(384)
    intro = "Recovered fragment from the old host:"
    content = f"{intro}\n{_pem_block('RSA ', body, terminator=False)}"
    result = redact_content(content)
    _assert_block_masked(result, body, intro, "")
    assert result.startswith(f"{intro}\n[REDACTED]")


@pytest.mark.parametrize("spans", [[], None])
def test_redact_with_no_recorded_spans_still_masks_complete_block(spans):
    """CROSS-01 acceptance: with no recorded spans the complete block is
    still masked — no body byte survives. The supplementation must not
    depend on the caller supplying a non-empty span list."""
    body = _pem_body()
    intro, outro = "Before the block.", "After the block."
    content = f"{intro}\n{_pem_block('', body)}\n{outro}"
    result = redact(content, spans)
    _assert_block_masked(result, body, intro, outro)
    assert result == f"{intro}\n[REDACTED]\n{outro}"


def test_private_key_block_still_classifies_vault_with_complete_span():
    """Vault classification is not weakened: the finding is VAULT and the
    recorded span covers the complete block, not just the opening fence."""
    from mnemos.core.secret_detection import SecretClass, classify

    body = _pem_body()
    block = _pem_block("RSA ", body)
    content = "note\n" + block + "\ntail"
    finding = classify(content)
    assert finding.cls is SecretClass.VAULT
    assert "pem_private" in finding.reasons
    start = content.index("-----BEGIN")
    end = content.index("-----END RSA PRIVATE KEY-----") + len("-----END RSA PRIVATE KEY-----")
    assert (start, end) in finding.spans


def test_private_key_pattern_does_not_match_public_blocks_or_prose():
    """Bound: public certificate blocks and prose about key headers are
    not private-key spans (no over-redaction of non-credential text)."""
    from mnemos.core.secret_detection import private_key_spans

    cert = "-----BEGIN CERTIFICATE-----\nYWJjZGVmZ2hpamts\n-----END CERTIFICATE-----"
    assert private_key_spans(cert) == []
    prose = "The header line reads BEGIN PRIVATE KEY followed by base64 text."
    assert private_key_spans(prose) == []


@pytest.mark.parametrize("legacy", [False, True])
def test_stored_spans_mask_complete_block_on_every_sanitization_path(legacy):
    """Retrieval, history, webhook and embedding all mask the complete
    block — both with ingest-classified metadata and with legacy
    header-only spans recorded by an older classifier."""
    from mnemos.api.dependencies import UserContext
    from mnemos.api.read_policy import _content_redacted_for_embedding, _redacted_for_webhook
    from mnemos.mcp.tools.dag import _redact_history_content

    body = _pem_body()
    block = _pem_block("", body)
    intro, outro = "Runbook excerpt.", "Keep the prose around the key."
    content = f"{intro}\n{block}\n{outro}"

    if legacy:
        header = "-----BEGIN PRIVATE KEY-----"
        start = content.index(header)
        metadata = {"secret_redact_fields": {"content": [(start, start + len(header))]}}
        classified = SimpleNamespace(redact_fields={"content": [(start, start + len(header))]})
    else:
        classified = classify_persisted_text_fields(
            content=content, namespace="default", classified_at="ingest",
        )
        metadata = classified.metadata

    user = UserContext(
        user_id="example", group_ids=[], role="user", namespace="default", authenticated=True,
    )
    row = {
        "id": "mem_pem",
        "content": content,
        "category": "rules",
        "created": "2026-11-20T00:00:00Z",
        "metadata": metadata,
    }
    results = (
        row_to_memory(row, redact_secrets=True).content,
        _redact_history_content(row, user),
        _redacted_for_webhook(content, metadata),
        _content_redacted_for_embedding(content, classified),
        redact_field_with_stored(content, metadata, "content"),
    )
    for result in results:
        _assert_block_masked(result, body, intro, outro)
