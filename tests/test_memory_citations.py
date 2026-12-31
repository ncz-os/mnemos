"""Citations: the shared validator, the request models, the MCP tools and the MIF mapping.

A citation is the MIF v1.5.0 ``Citation`` object. ``citationType``,
``citationRole``, ``title`` and ``url`` are required and never filled in by
MNEMOS: an incomplete citation is refused wherever it enters.
"""

from __future__ import annotations

import copy

import pytest
from pydantic import ValidationError

from mnemos.core.server_metadata import (
    CALLER_SETTABLE_METADATA_KEYS,
    SERVER_MAINTAINED_METADATA_KEYS,
    metadata_for_update,
)
from mnemos.domain.memory_citations import (
    CITATION_ROLES,
    CITATION_TYPES,
    CITATIONS_MAX_ITEMS,
    CITATIONS_METADATA_KEY,
    CitationValidationError,
    citations_metadata_update,
    extract_citations,
    reject_malformed_reserved_citations,
    validate_citations,
)
from mnemos.domain.models import MemoryCreateRequest, MemoryUpdateRequest, row_to_memory
from mnemos.mcp.tools import memory as mcp_memory
from mnemos.portability import mif

MINIMAL = {
    "citationType": "paper",
    "citationRole": "supports",
    "title": "Attention Is All You Need",
    "url": "https://arxiv.org/abs/1706.03762",
}
FULL = {
    "@type": "Citation",
    "citationType": "acme:memo",
    "citationRole": "acme:cited-by",
    "title": "Internal memo",
    "url": "urn:example:memo:42",
    "author": [
        {
            "@type": "EntityReference",
            "entity": {"@id": "urn:mif:entity:person:jane-smith"},
            "entityType": "Person",
            "name": "Jane Smith",
            "role": "author",
        }
    ],
    "date": "2024-02-29",
    "accessed": "2026-12-01",
    "relevance": 0.75,
    "note": "Section 3 only.\nSee the appendix.",
}


def _schema_errors(citations: list[dict]) -> list[str]:
    concept = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": "urn:mif:11111111-1111-4111-8111-111111111111",
        "conceptType": "semantic",
        "content": "body",
        "created": "2026-01-01T00:00:00+00:00",
        "citations": citations,
    }
    return mif.validate_concept(concept)


# ── the validator ────────────────────────────────────────────────────────────


def test_a_minimal_citation_is_stored_with_its_type_and_nothing_else_added():
    assert validate_citations([MINIMAL]) == [{"@type": "Citation", **MINIMAL}]


def test_the_input_is_not_changed_and_order_is_kept():
    given = [copy.deepcopy(FULL), dict(MINIMAL)]
    before = copy.deepcopy(given)
    stored = validate_citations(given)
    assert given == before
    assert stored == [FULL, {"@type": "Citation", **MINIMAL}]
    assert list(stored[0]) == list(FULL)


def test_none_means_not_given_and_an_empty_list_stays_empty():
    assert validate_citations(None) is None
    assert validate_citations([]) == []


@pytest.mark.parametrize("missing", ["citationType", "citationRole", "title", "url"])
def test_a_missing_required_field_is_refused_never_filled_in(missing):
    citation = {key: value for key, value in MINIMAL.items() if key != missing}
    with pytest.raises(CitationValidationError) as raised:
        validate_citations([MINIMAL, citation])
    assert raised.value.field == f"[1].{missing}"
    with pytest.raises(CitationValidationError):
        validate_citations([{**MINIMAL, missing: None}])


@pytest.mark.parametrize(
    "change",
    [
        {"@type": "Reference"},
        {"citationType": "blog"},
        {"citationType": "acme:"},
        {"citationRole": "agrees"},
        {"title": ""},
        {"title": "   "},
        {"title": "a\x00b"},
        {"title": 7},
        {"url": "not a url"},
        {"url": "example.com/page"},
        {"url": "https://example.com/a b"},
        {"url": "https://example.com/\u00e9"},
        {"author": 5},
        {"author": {"name": "Jane"}},
        {"author": {"@type": "EntityReference", "entity": {"@id": "person:jane"}}},
        {"author": {"@type": "EntityReference", "entity": {"@id": "urn:mif:entity:p:j"}, "extra": 1}},
        {"author": ["Jane Smith"]},
        {"date": "2024"},
        {"date": "2024-02-30"},
        {"accessed": "2026-12-01T00:00:00Z"},
        {"relevance": 1.5},
        {"relevance": -0.1},
        {"relevance": True},
        {"relevance": "0.5"},
        {"relevance": 10 ** 399},
        {"relevance": -(10 ** 399)},
        {"relevance": float("nan")},
        {"relevance": float("inf")},
        {"note": "x" * 1001},
        {"publisher": "ACM"},
    ],
)
def test_malformed_citations_are_refused(change):
    with pytest.raises(CitationValidationError):
        validate_citations([{**MINIMAL, **change}])


def test_non_list_values_and_oversized_lists_are_refused():
    for value in (MINIMAL, "x", 3):
        with pytest.raises(CitationValidationError):
            validate_citations(value)
    with pytest.raises(CitationValidationError):
        validate_citations([MINIMAL] * (CITATIONS_MAX_ITEMS + 1))
    with pytest.raises(CitationValidationError):
        validate_citations(["https://example.com"])


def test_every_named_type_and_role_is_accepted_and_valid_for_the_schema():
    citations = [
        {**MINIMAL, "citationType": kind, "citationRole": CITATION_ROLES[index % len(CITATION_ROLES)]}
        for index, kind in enumerate(CITATION_TYPES)
    ]
    citations += [{**MINIMAL, "citationRole": role} for role in CITATION_ROLES]
    stored = validate_citations(citations)
    assert len(stored) == len(citations)
    assert _schema_errors(stored) == []


def test_what_the_validator_stores_is_valid_for_the_published_schema():
    stored = validate_citations(
        [FULL, MINIMAL, {**MINIMAL, "author": "Vaswani et al."}, {**MINIMAL, "author": FULL["author"][0]}]
    )
    assert _schema_errors(stored) == []


@pytest.mark.parametrize("missing", ["citationType", "citationRole", "title", "url"])
def test_the_published_schema_also_requires_the_four_fields(missing):
    citation = {"@type": "Citation", **{key: value for key, value in MINIMAL.items() if key != missing}}
    assert _schema_errors([citation])


# ── the reserved metadata key ────────────────────────────────────────────────


def test_generic_metadata_may_carry_only_the_stored_shape():
    stored = validate_citations([MINIMAL])
    reject_malformed_reserved_citations({"note": "x"})
    reject_malformed_reserved_citations({CITATIONS_METADATA_KEY: stored})
    for value in ([MINIMAL], [], "x", [{**stored[0], "title": ""}], None):
        with pytest.raises(CitationValidationError):
            reject_malformed_reserved_citations({CITATIONS_METADATA_KEY: value})


def test_reads_return_the_valid_entries_and_leave_the_rest_alone():
    stored = validate_citations([MINIMAL])[0]
    metadata = {CITATIONS_METADATA_KEY: [stored, {"title": "no url"}, "text", MINIMAL]}
    before = copy.deepcopy(metadata)
    assert extract_citations(metadata) == [stored, stored]
    assert metadata == before
    assert extract_citations({CITATIONS_METADATA_KEY: "x"}) == []
    assert extract_citations({}) == [] and extract_citations(None) == []


def test_the_merge_sets_replaces_and_removes():
    stored = validate_citations([MINIMAL])
    assert citations_metadata_update({"a": 1}, None) == {"a": 1}
    assert citations_metadata_update({"a": 1}, [MINIMAL]) == {"a": 1, CITATIONS_METADATA_KEY: stored}
    assert citations_metadata_update(None, [MINIMAL]) == {CITATIONS_METADATA_KEY: stored}
    assert citations_metadata_update({"a": 1, CITATIONS_METADATA_KEY: stored}, []) == {"a": 1}
    with pytest.raises(CitationValidationError):
        citations_metadata_update({"a": 1}, [{"title": "x"}])


def test_citations_are_a_maintained_key_a_caller_may_set():
    assert CITATIONS_METADATA_KEY in SERVER_MAINTAINED_METADATA_KEYS
    assert CITATIONS_METADATA_KEY in CALLER_SETTABLE_METADATA_KEYS
    stored = validate_citations([MINIMAL])
    kept = metadata_for_update({CITATIONS_METADATA_KEY: stored, "note": "old"}, {"note": "new"})
    assert kept == {"note": "new", CITATIONS_METADATA_KEY: stored}


# ── request and response models ──────────────────────────────────────────────


def test_create_and_update_requests_validate_through_the_shared_helper():
    created = MemoryCreateRequest(content="x", citations=[MINIMAL])
    assert created.citations == [{"@type": "Citation", **MINIMAL}]
    assert MemoryCreateRequest(content="x").citations is None
    assert MemoryUpdateRequest(citations=[]).citations == []
    assert MemoryUpdateRequest().citations is None
    for model in (MemoryCreateRequest, MemoryUpdateRequest):
        with pytest.raises(ValidationError) as raised:
            model(content="x", citations=[{"title": "T", "url": "https://example.com"}])
        assert "citationType is required" in str(raised.value)
        with pytest.raises(ValidationError):
            model(content="x", metadata={CITATIONS_METADATA_KEY: [{"title": "T"}]})


def test_the_request_schema_names_the_required_fields():
    schema = MemoryCreateRequest.model_json_schema()["properties"]["citations"]
    assert set(schema["items"]["required"]) == {"citationType", "citationRole", "title", "url"}


def test_a_read_surfaces_the_valid_citations_of_a_row():
    stored = validate_citations([FULL])
    row = {
        "id": "mem_1",
        "content": "body",
        "category": "facts",
        "created": "2026-01-01T00:00:00+00:00",
        "metadata": {CITATIONS_METADATA_KEY: stored + [{"title": "broken"}]},
    }
    item = row_to_memory(row)
    assert item.citations == stored
    assert row_to_memory({**row, "metadata": {}}).citations is None


# ── MCP tools ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_mcp_create_update_and_bulk_send_validated_citations(monkeypatch):
    calls: list[tuple[str, dict, str]] = []

    async def _post(path, body, method="POST"):
        calls.append((path, body, method))
        return {"ok": True}

    monkeypatch.setattr(mcp_memory, "_rest_post", _post)
    monkeypatch.setattr(mcp_memory, "_connector_namespace", lambda: None)
    stored = [{"@type": "Citation", **MINIMAL}]

    await mcp_memory.tool_create_memory("body", citations=[MINIMAL])
    await mcp_memory.tool_create_memory("body")
    await mcp_memory.tool_update_memory("mem_1", citations=[MINIMAL])
    await mcp_memory.tool_update_memory("mem_1", citations=[])
    await mcp_memory.tool_update_memory("mem_1", content="new")
    assert calls[0][1]["citations"] == stored
    assert "citations" not in calls[1][1]
    assert calls[2] == ("/v1/memories/mem_1", {"citations": stored}, "PATCH")
    assert calls[3][1] == {"citations": []}
    assert "citations" not in calls[4][1]

    for tool, args in (
        (mcp_memory.tool_create_memory, ("body",)),
        (mcp_memory.tool_update_memory, ("mem_1",)),
    ):
        with pytest.raises(ValueError, match="citationRole is required"):
            await tool(*args, citations=[{"citationType": "paper", "title": "T", "url": "https://example.com"}])
        with pytest.raises(ValueError, match="reserved"):
            await tool(*args, metadata={CITATIONS_METADATA_KEY: [MINIMAL]})
    assert len(calls) == 5


def test_the_mcp_manifest_describes_citations_on_create_update_and_bulk():
    for name in ("create_memory", "update_memory"):
        items = mcp_memory.TOOLS[name]["parameters"]["citations"]["items"]
        assert set(items["required"]) == {"citationType", "citationRole", "title", "url"}
    bulk = mcp_memory.TOOLS["bulk_create_memories"]["parameters"]["memories"]["items"]["properties"]
    assert "citations" in bulk


# ── MIF export and import ────────────────────────────────────────────────────


def _memory(metadata: dict) -> dict:
    return {
        "id": "mem_cite",
        "content": "Transformers use attention.",
        "category": "facts",
        "namespace": "team",
        "created": "2026-01-01T00:00:00+00:00",
        "updated": "2026-01-02T00:00:00+00:00",
        "metadata": metadata,
    }


def test_stored_citations_are_exported_and_valid():
    stored = validate_citations([FULL, MINIMAL])
    concept = mif.export_concept(_memory({CITATIONS_METADATA_KEY: stored}))
    assert concept["citations"] == stored
    assert mif.validate_concept(concept) == []
    assert "citations" in mif.concept_to_markdown(concept)


def test_mif_skips_stored_citations_with_out_of_range_integer_relevance():
    stored = validate_citations([MINIMAL])
    concept = mif.export_concept(_memory({CITATIONS_METADATA_KEY: [
        {**stored[0], "relevance": 10 ** 399},
        stored[0],
    ]}))
    assert concept["citations"] == stored


def test_only_complete_citations_are_exported_and_none_is_built_from_the_origin():
    origin = {"kind": "url", "ref": "https://example.com/paper.pdf", "title": "A paper"}
    concept = mif.export_concept(_memory({"origin": origin}))
    assert "citations" not in concept
    assert concept["documents"][0]["url"] == origin["ref"]
    broken = {CITATIONS_METADATA_KEY: [{"title": "A paper", "url": origin["ref"]}], "origin": origin}
    concept = mif.export_concept(_memory(broken))
    assert "citations" not in concept
    assert mif.validate_concept(concept) == []


def test_a_vault_concept_carries_no_citations():
    stored = validate_citations([MINIMAL])
    concept = mif.export_concept({**_memory({CITATIONS_METADATA_KEY: stored}), "namespace": "vault"})
    assert "citations" not in concept


def test_export_then_import_keeps_the_citations_as_row_data():
    stored = validate_citations([FULL, MINIMAL])
    concept = mif.export_concept(_memory({CITATIONS_METADATA_KEY: stored}))
    again = mif.markdown_to_concept(mif.concept_to_markdown(concept))
    memory = mif.concept_to_memory(again)
    assert memory["metadata"][CITATIONS_METADATA_KEY] == stored
    envelope = memory["metadata"].get(mif.ENVELOPE_KEY) or {}
    assert "citations" not in (envelope.get("fields") or {})
    assert mif.export_concept({**_memory({}), **memory})["citations"] == stored


def test_a_foreign_concept_keeps_its_citations_through_import_and_export():
    foreign = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": "urn:mif:22222222-2222-4222-8222-222222222222",
        "conceptType": "semantic",
        "content": "Authored elsewhere.",
        "created": "2026-03-01T00:00:00+00:00",
        "citations": [FULL, {"@type": "Citation", **MINIMAL}],
    }
    assert mif.validate_concept(foreign) == []
    memory = mif.concept_to_memory(copy.deepcopy(foreign))
    assert memory["metadata"][CITATIONS_METADATA_KEY] == foreign["citations"]
    exported = mif.export_concept({"id": "mem_new", **memory})
    assert exported["citations"] == foreign["citations"]
    assert mif.validate_concept(exported) == []


def test_citations_the_validator_would_not_store_are_preserved_verbatim():
    odd = {"@type": "Citation", **MINIMAL, "title": "T" * 2000}
    foreign = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": "urn:mif:33333333-3333-4333-8333-333333333333",
        "conceptType": "semantic",
        "content": "Authored elsewhere.",
        "created": "2026-03-01T00:00:00+00:00",
        "citations": [odd],
    }
    assert mif.validate_concept(foreign) == []
    memory = mif.concept_to_memory(copy.deepcopy(foreign))
    assert CITATIONS_METADATA_KEY not in memory["metadata"]
    assert memory["metadata"][mif.ENVELOPE_KEY]["fields"]["citations"] == [odd]
    assert mif.export_concept({"id": "mem_new", **memory})["citations"] == [odd]


def test_citations_written_after_import_replace_the_preserved_ones():
    odd = {"@type": "Citation", **MINIMAL, "title": "T" * 2000}
    envelope = {"v": 1, "fields": {"citations": [odd], "title": "Kept title"}}
    newer = validate_citations([FULL])
    concept = mif.export_concept(_memory({mif.ENVELOPE_KEY: envelope, CITATIONS_METADATA_KEY: newer}))
    assert concept["citations"] == newer
    assert concept["title"] == "Kept title"


@pytest.mark.parametrize("parked", [False, True])
def test_edited_extended_citations_replace_the_sidecar_list(parked):
    from mnemos.portability import charon

    odd = {"@type": "Citation", **MINIMAL, "title": "T" * 2000}
    fields = {"citations": [odd]}
    if parked:
        fields["title"] = 7
    row = _memory({mif.ENVELOPE_KEY: {"v": 1, "fields": fields}})
    concept = mif.export_concept(row)
    assert concept.pop("citations") == [odd]
    removed = charon._merge_memory_import_row(mif.concept_to_memory(concept), row)
    assert "citations" not in mif.export_concept(removed)
    concept["citations"] = [{**odd, "title": "A" * 2000}]
    edited = charon._merge_memory_import_row(mif.concept_to_memory(concept), row)
    assert mif.export_concept(edited)["citations"] == concept["citations"]
    assert fields["citations"] == [odd]
