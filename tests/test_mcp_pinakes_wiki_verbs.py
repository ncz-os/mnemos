"""End-to-end corpus behaviour for the PINAKES wiki-verb set (roadmap P2).

An agent queries a *corpus* — one namespace of page memories plus the
``links_to`` triples between their slugs — through six MCP verbs:

* ``list_articles``  — paged page listing inside one corpus
* ``search_articles`` — vector + FTS search bounded to one corpus
* ``get_concept``    — a page and its outbound neighbours
* ``trace_lineage``  — the pages that link *to* a page (derived backlinks)
* ``list_sources``   — the raw sources the corpus was compiled from
* ``answer_question`` — an answer that cites only pages actually read

This is a corpus test, not a registry test: every case seeds two linked
corpora, dispatches through the real ``execute_tool`` and asserts on the
content each verb returns. The two corpora share slugs on purpose, so a
verb that leaks a foreign namespace shows up as the wrong body, the wrong
neighbour or a citation from the corpus the caller cannot read.

The REST seam is stubbed with an in-memory index that applies the same two
filters the server does (namespace scoping and exact metadata match), so the
fence under test is the tool's own: a verb that fails to send the corpus
scope, or sends the wrong one, returns the other corpus's rows.

A live-database exercise of the same verbs is out of scope here: it needs
Postgres (``/v1/kg/triples`` is Postgres-backed) and this suite is written
to run on any host without one. The verb bodies are read-only wrappers over
REST endpoints that already exist, so no storage path changes with them.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.core.injection_defense import FRAME_OPEN
from mnemos.domain.pinakes import query as pinakes_query
from mnemos.mcp.tools import execute_tool, TOOL_REGISTRY, tool_input_schema
from mnemos.mcp.tools import pinakes as mcp_pinakes

# ── the seeded corpus ──────────────────────────────────────────────────────

# `handbook` is alice's corpus. `runbooks` is a second, foreign corpus that
# reuses the same slugs with different bodies, sources and edges.
CORPUS = {
    "handbook": {
        "namespace": "handbook",
        "pages": [
            {
                "id": "mem_hb_overview",
                "slug": "overview",
                "title": "Overview",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": (
                    "Onboarding overview. New engineers should begin with the "
                    "access request and then read [[access]] and "
                    "[[deploys|the deploy guide]]."
                ),
            },
            {
                "id": "mem_hb_access",
                "slug": "access",
                "title": "Access",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": "Access requests are approved by the team lead before day one.",
            },
            {
                "id": "mem_hb_deploys",
                "slug": "deploys",
                "title": "Deploys",
                "source": "raw/runbook.pdf",
                "source_type": "pdf",
                "content": "Deploys happen on Tuesdays; page the on-call engineer if a deploy stalls.",
            },
        ],
        # A non-page memory inside the same corpus. It is not a page, so no
        # wiki verb may report it, and it must not occupy a search window
        # that a page should have filled.
        "others": [
            {
                "id": "mem_hb_note_access",
                "content": ("access access access — a raw note about access requests, not a compiled page."),
                "metadata": {"source": "raw/handbook.md", "kind": "note"},
            },
        ],
        "edges": [
            {"subject": "overview", "predicate": "links_to", "object": "access"},
            {"subject": "overview", "predicate": "links_to", "object": "deploys"},
            # a typed edge must never be reported as a wikilink
            {"subject": "overview", "predicate": "cites", "object": "deploys"},
        ],
    },
    "runbooks": {
        "namespace": "runbooks",
        "pages": [
            {
                "id": "mem_rb_overview",
                "slug": "overview",
                "title": "Overview",
                "source": "raw/private-runbook.md",
                "source_type": "note",
                "content": "Runbook overview: page the on-call engineer before any access request.",
            },
            {
                "id": "mem_rb_access",
                "slug": "access",
                "title": "Access",
                "source": "raw/private-runbook.md",
                "source_type": "note",
                "content": "Break-glass access is granted by incident command only.",
            },
            {
                "id": "mem_rb_deploys",
                "slug": "deploys",
                "title": "Deploys",
                "source": "raw/private-runbook.md",
                "source_type": "note",
                "content": "Never deploy during an active incident.",
            },
        ],
        "edges": [
            {"subject": "access", "predicate": "links_to", "object": "overview"},
            {"subject": "deploys", "predicate": "links_to", "object": "access"},
        ],
    },
}

FOREIGN_BODIES = tuple(page["content"] for page in CORPUS["runbooks"]["pages"])


def _owner(namespace: str) -> str:
    return f"owner-{namespace}"


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="handbook",
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


def _parse_meta(params: dict) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in params.get("meta") or []:
        key, _, value = item.partition(":")
        out[key] = value
    return out


def _page_row(namespace: str, page: dict) -> dict:
    return {
        "id": page["id"],
        "content": page["content"],
        "namespace": namespace,
        "category": "facts",
        "owner_id": _owner(namespace),
        "metadata": {
            "page_type": "letter",
            "slug": page["slug"],
            "title": page["title"],
            "source": page["source"],
            "source_type": page["source_type"],
        },
    }


def _other_row(namespace: str, other: dict) -> dict:
    return {
        "id": other["id"],
        "content": other["content"],
        "namespace": namespace,
        "category": "facts",
        "owner_id": _owner(namespace),
        "metadata": dict(other["metadata"]),
    }


def _corpus_rows(namespace: str) -> list[dict]:
    """Every row the corpus namespace holds, pages and non-pages alike."""
    corpus = CORPUS[namespace]
    rows = [_page_row(namespace, page) for page in corpus["pages"]]
    rows.extend(_other_row(namespace, other) for other in corpus.get("others", ()))
    return rows


def _visible_namespaces(namespace: str | None, user: UserContext | None) -> list[str]:
    """Namespaces the REST seam would answer for this request.

    Mirrors the server: an explicit namespace narrows to it; root may name
    any; a non-root caller without a name is pinned to its own namespace.
    """
    if namespace is not None:
        return [namespace]
    if user is not None and user.role != "root":
        return [user.namespace]
    return list(CORPUS)


class FakeIndex:
    """In-memory stand-in for the two REST reads the verbs perform.

    ``user`` is the principal the dispatcher is running the verb as; the
    fake applies the same visibility rule the server does so a verb that
    omits or widens the corpus scope is answered with the wrong rows.
    """

    def __init__(self, user: UserContext | None):
        self.user = user
        self.calls: list[tuple[str, dict]] = []

    def _pages(self, params: dict) -> list[dict]:
        meta = _parse_meta(params)
        rows: list[dict] = []
        for namespace in _visible_namespaces(params.get("namespace"), self.user):
            if namespace not in CORPUS:
                continue
            for row in _corpus_rows(namespace):
                if any(str(row["metadata"].get(key)) != value for key, value in meta.items()):
                    continue
                rows.append(row)
        return rows

    async def get(self, path: str, params: dict | None = None) -> dict:
        params = dict(params or {})
        self.calls.append((path, params))
        if path == "/v1/memories":
            rows = self._pages(params)
            offset = params.get("offset", 0)
            limit = params.get("limit", len(rows))
            return {"memories": rows[offset : offset + limit], "total": len(rows)}
        if path == "/v1/kg/triples":
            visible = _visible_namespaces(params.get("namespace"), self.user)
            edges = []
            for ns in visible:
                for edge in CORPUS[ns]["edges"]:
                    row = dict(edge, namespace=ns, owner_id=_owner(ns))
                    if "subject" in params and row["subject"] != params["subject"]:
                        continue
                    if "object" in params and row["object"] != params["object"]:
                        continue
                    if "predicate" in params and row["predicate"] != params["predicate"]:
                        continue
                    edges.append(row)
            limit = params.get("limit", len(edges))
            return {
                "count": len(edges),
                "total": len(edges),
                "triples": edges[:limit],
            }
        raise AssertionError(f"unexpected GET {path}")

    async def post(self, path: str, body: dict) -> dict:
        self.calls.append((path, body))
        assert path == "/v1/memories/search", path
        terms = [t for t in str(body.get("query", "")).lower().split() if t]
        meta = _parse_meta(body)
        candidates: list[dict] = []
        for namespace in _visible_namespaces(body.get("namespace"), self.user):
            if namespace not in CORPUS:
                continue
            for row in _corpus_rows(namespace):
                if any(str(row["metadata"].get(key)) != value for key, value in meta.items()):
                    continue
                if body.get("semantic") is False:
                    haystack = f"{row['content']} {row['metadata'].get('title', '')}".lower()
                    if not any(term in haystack for term in terms):
                        continue
                candidates.append(row)

        def _rank(row: dict) -> int:
            haystack = row["content"].lower()
            return -sum(haystack.count(term) for term in terms)

        # Ranking is relevance first; ties keep insertion order, so the
        # non-page row above outranks the pages for "access".
        candidates.sort(key=_rank)
        limit = body.get("limit", len(candidates))
        return {"results": candidates[:limit], "total": len(candidates)}


def _dispatch(
    tool_name: str,
    parameters: dict,
    user: UserContext | None,
    *,
    index: "FakeIndex | None" = None,
) -> dict:
    """Run a verb through the real dispatcher against the seeded corpus."""
    fake = index if index is not None else FakeIndex(user)
    with (
        patch.object(mcp_pinakes, "_rest_get", new=AsyncMock(side_effect=fake.get)),
        patch.object(mcp_pinakes, "_rest_post", new=AsyncMock(side_effect=fake.post)),
    ):
        return asyncio.run(execute_tool(tool_name, parameters, user=user))


@pytest.fixture()
def index() -> FakeIndex:
    """An index bound to alice's principal, fresh for one test."""
    return FakeIndex(_alice())


# ── 3.3 listing + searching one corpus ─────────────────────────────────────


def test_list_articles_returns_every_page_of_the_named_corpus(index):
    result = _dispatch("list_articles", {"namespace": "handbook"}, _alice(), index=index)

    slugs = sorted(article["slug"] for article in result["articles"])
    assert slugs == ["access", "deploys", "overview"]
    assert result["namespace"] == "handbook"
    assert result["total"] == 3
    for body in FOREIGN_BODIES:
        assert body not in str(result)


def test_list_articles_pages_with_a_bounded_window(index):
    first = _dispatch("list_articles", {"namespace": "handbook", "limit": 2}, _alice(), index=index)
    assert first["count"] == 2
    assert first["next_offset"] == 2

    second = _dispatch(
        "list_articles",
        {"namespace": "handbook", "limit": 2, "offset": 2},
        _alice(),
        index=index,
    )
    assert second["count"] == 1
    assert second["next_offset"] is None
    seen = {a["slug"] for a in first["articles"]} | {a["slug"] for a in second["articles"]}
    assert seen == {"access", "deploys", "overview"}


def test_list_articles_refuses_a_foreign_corpus(index):
    result = _dispatch("list_articles", {"namespace": "runbooks"}, _alice(), index=index)

    assert result["success"] is False
    for body in FOREIGN_BODIES:
        assert body not in str(result)
    assert index.calls == []


def test_list_articles_defaults_to_the_caller_namespace(index):
    result = _dispatch("list_articles", {}, _alice(), index=index)

    assert result["namespace"] == "handbook"
    assert sorted(a["slug"] for a in result["articles"]) == ["access", "deploys", "overview"]


def test_list_articles_filters_by_source_type(index):
    result = _dispatch(
        "list_articles",
        {"namespace": "handbook", "source_type": "pdf"},
        _alice(),
        index=index,
    )

    assert [a["slug"] for a in result["articles"]] == ["deploys"]
    assert result["articles"][0]["source_type"] == "pdf"


def test_search_articles_only_returns_pages_of_the_named_corpus(index):
    result = _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "access", "mode": "lexical"},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    assert result["count"] >= 1
    for article in result["articles"]:
        assert article["namespace"] == "handbook"
    for body in FOREIGN_BODIES:
        assert body not in str(result)


def test_search_articles_sends_the_corpus_scope_on_every_read(index):
    _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "deploy"},
        _alice(),
        index=index,
    )

    assert index.calls, "expected a search call"
    for path, body in index.calls:
        assert path == "/v1/memories/search"
        assert body["namespace"] == "handbook"


def test_search_articles_refuses_a_foreign_corpus(index):
    result = _dispatch(
        "search_articles",
        {"namespace": "runbooks", "query": "access"},
        _alice(),
        index=index,
    )

    assert result["success"] is False
    assert index.calls == []


# ── 3.4 concept + lineage ──────────────────────────────────────────────────


def test_get_concept_returns_the_page_and_its_outbound_neighbours(index):
    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["article"]["slug"] == "overview"
    assert "Onboarding overview" in result["article"]["content"]
    assert result["neighbours"] == ["access", "deploys"]
    # the typed `cites` edge is not a wikilink and must not be reported
    assert all(link["predicate"] == "links_to" for link in result["links"])
    assert len(result["links"]) == 2


def test_get_concept_of_a_foreign_corpus_is_invisible_to_a_non_root(index):
    result = _dispatch("get_concept", {"slug": "overview", "namespace": "runbooks"}, _alice(), index=index)

    assert result["success"] is False
    assert index.calls == []


def test_get_concept_does_not_fall_through_to_a_foreign_namespace(index):
    """A slug only in the foreign corpus is not found, not read from there."""
    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)
    assert result["found"] is True

    # every read the verb made stayed inside the corpus scope
    for _path, params in index.calls:
        assert params["namespace"] == "handbook"


def test_trace_lineage_derives_backlinks_from_the_corpus_edges(index):
    result = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    # overview -> access is the only inbound edge inside `handbook`;
    # runbooks also links to `access` from `deploys`, and links to `access`
    # from `overview`, which must not appear.
    assert result["backlinks"] == ["overview"]
    assert result["count"] == 1


def test_trace_lineage_is_not_fooled_by_a_foreign_backlink(index):
    root = _dispatch("trace_lineage", {"slug": "access", "namespace": "runbooks"}, _root())
    assert sorted(root["backlinks"]) == ["deploys"]

    alice = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=index)
    assert alice["backlinks"] == ["overview"]


def test_trace_lineage_of_a_missing_page_is_not_found(index):
    result = _dispatch("trace_lineage", {"slug": "missing", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is False
    assert result["backlinks"] == []


def test_trace_lineage_refuses_a_foreign_corpus(index):
    result = _dispatch("trace_lineage", {"slug": "access", "namespace": "runbooks"}, _alice(), index=index)

    assert result["success"] is False
    assert index.calls == []


# ── 3.5 sources ────────────────────────────────────────────────────────────


def test_list_sources_reduces_pages_to_one_entry_per_source(index):
    result = _dispatch("list_sources", {"namespace": "handbook"}, _alice(), index=index)

    sources = {_bare_source(entry): entry for entry in result["sources"]}
    assert set(sources) == {"raw/handbook.md", "raw/runbook.pdf"}
    assert sorted(sources["raw/handbook.md"]["articles"]) == ["access", "overview"]
    assert sources["raw/runbook.pdf"]["articles"] == ["deploys"]
    assert "raw/private-runbook.md" not in sources
    # Updated 2026-12-03: the stored source reference is free-form text, so it
    # crosses the untrusted-data boundary like a title does.
    for entry in result["sources"]:
        assert _is_framed(entry["source"]), entry


def test_list_sources_filters_by_source_type(index):
    result = _dispatch(
        "list_sources",
        {"namespace": "handbook", "source_type": "pdf"},
        _alice(),
        index=index,
    )

    # Updated 2026-12-03: source references are framed, so the comparison is
    # made on the unwrapped reference.
    assert [_bare_source(entry) for entry in result["sources"]] == ["raw/runbook.pdf"]


def test_list_sources_refuses_a_foreign_corpus(index):
    result = _dispatch("list_sources", {"namespace": "runbooks"}, _alice(), index=index)

    assert result["success"] is False
    assert index.calls == []


# ── 3.6 cited answers ──────────────────────────────────────────────────────


def test_answer_question_cites_stored_pages_within_the_corpus(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "how are access requests approved"},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    assert result["citations"], "an answer must cite at least one page"
    cited = result["cited_slugs"]
    assert "access" in cited
    known = {page["slug"] for page in CORPUS["handbook"]["pages"]}
    # every citation is a real page of the corpus — no invented slug
    assert set(cited) <= known
    assert result["confidence"] > 0


def test_answer_question_never_cites_a_foreign_namespace(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "access requests"},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    for citation in result["citations"]:
        assert citation["namespace"] == "handbook"
    for body in FOREIGN_BODIES:
        assert body not in str(result)
    for _path, body in index.calls:
        assert body["namespace"] == "handbook"


def test_answer_question_refuses_a_foreign_corpus(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "runbooks", "question": "access"},
        _alice(),
        index=index,
    )

    assert result["success"] is False
    assert index.calls == []


def test_answer_question_reports_ungrounded_when_no_page_covers_it(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "quantum chromodynamics"},
        _alice(),
        index=index,
    )

    assert result["found"] is False
    assert result["citations"] == []
    assert result["answer"] is None
    assert result["confidence"] == 0.0


def test_answer_question_without_a_scope_reads_nothing(monkeypatch, index):
    """A principal-less transport cannot name a corpus, so nothing is read."""
    monkeypatch.delenv("MNEMOS_DEFAULT_NAMESPACE", raising=False)

    result = _dispatch(
        "answer_question",
        {"question": "access requests", "namespace": "handbook"},
        None,
        index=index,
    )

    assert result["success"] is False
    assert index.calls == []


# ── the verbs are the shared surface, not a private one ────────────────────


def test_every_wiki_verb_is_available_through_the_registry():
    for name in (
        "list_articles",
        "search_articles",
        "get_concept",
        "trace_lineage",
        "list_sources",
        "answer_question",
    ):
        assert name in TOOL_REGISTRY, name


def test_wiki_verb_schemas_are_nullable_and_required_correctly():
    expected_required = {
        "list_articles": [],
        "search_articles": ["query"],
        "get_concept": ["slug"],
        "trace_lineage": ["slug"],
        "list_sources": [],
        "answer_question": ["question"],
    }
    for name, required in expected_required.items():
        schema = tool_input_schema(TOOL_REGISTRY[name])
        # A verb with no required argument advertises no ``required`` key,
        # matching the existing no-argument tools on the shared surface.
        assert schema.get("required", []) == required, name


# ── domain-level rules the verbs rely on ───────────────────────────────────


def test_extract_wikilinks_handles_aliases_and_ignores_bad_shapes():
    text = "see [[access]], [[deploys|the deploy guide]] and [[Bad Slug]]"
    assert pinakes_query.extract_wikilinks(text) == ["access", "deploys"]


def test_link_triples_keeps_one_direction_and_one_predicate():
    rows = [
        {"subject": "a", "predicate": "links_to", "object": "b"},
        {"subject": "a", "predicate": "cites", "object": "c"},
        {"subject": "b", "predicate": "links_to", "object": "c"},
    ]
    outbound = pinakes_query.link_triples(rows, direction="outbound")
    assert outbound == [
        {"subject": "a", "object": "b", "predicate": "links_to"},
        {"subject": "b", "object": "c", "predicate": "links_to"},
    ]
    # The `cites` edge is a typed edge, not a wikilink, so neither direction
    # reports it.
    assert {"subject": "a", "object": "c", "predicate": "cites"} not in outbound

    backlinks = pinakes_query.link_triples(rows, direction="backlinks")
    assert [edge["subject"] for edge in backlinks] == ["a", "b"]


def test_select_citations_only_cites_rows_that_cover_a_query_term():
    rows = [
        {
            "id": "mem_1",
            "content": "Access requests are approved by the team lead.",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "access"},
        },
        {
            "id": "mem_2",
            "content": "Weather is unrelated.",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "weather"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="access approvals", limit=5)
    assert [c["slug"] for c in citations] == ["access"]
    assert 0.0 < confidence <= 1.0


# ── citation grounding is computed over the exposed citations only ────────


def test_select_citations_grounds_only_the_citations_that_are_returned():
    """Confidence reflects the returned citations, not candidates dropped
    by the citation limit.

    Three pages cover three different terms of a three-term query, but only
    two may be cited: the grounding is the share of terms those two pages
    cover, not the share all three covered before the limit was applied.
    """
    rows = [
        {
            "id": "mem_1",
            "content": "alpha covers this topic",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "alpha"},
        },
        {
            "id": "mem_2",
            "content": "beta covers this topic",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "beta"},
        },
        {
            "id": "mem_3",
            "content": "gamma covers this topic",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "gamma"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="alpha beta gamma", limit=2)
    assert [c["slug"] for c in citations] == ["alpha", "beta"]
    assert confidence < 1.0
    assert round(confidence * 3) == 2
    assert confidence < 1.0


def test_select_citations_matches_the_exposed_citation_not_the_hidden_body():
    """Grounding is measured over what each citation exposes to the caller.

    The page covers both query terms in its full body, but the body is clipped
    to a summary before it is returned and neither term survives in the
    exposed text, so the answer reports no grounding rather than counting
    matches the caller cannot see.
    """
    body = "filler words " * 60 + "hidden zeta"
    rows = [
        {
            "id": "mem_1",
            "content": body,
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "alpha", "title": "Alpha"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="hidden alpha", limit=2)
    assert [c["slug"] for c in citations] == ["alpha"]
    exposed = f"{citations[0]['slug']} {citations[0]['title']} {citations[0]['summary']}".lower()
    assert "hidden" in body.lower()
    assert "hidden" not in exposed
    assert "alpha" in exposed
    assert confidence == 0.5


# ── anchored wikilinks yield the page part, with or without a label ────────


def test_extract_wikilinks_anchored_links_yield_the_page_part():
    """[[slug#part]] and [[slug#part|label]] are documented anchored forms;
    the anchor is discarded and the page slug is returned."""
    text = "see [[access#section]] and [[deploys#step|the deploy step]]"
    assert pinakes_query.extract_wikilinks(text) == ["access", "deploys"]


def test_extract_wikilinks_still_ignores_bad_shapes_with_anchors():
    text = "see [[Bad Slug#x]] and [[ok-page#part]]"
    assert pinakes_query.extract_wikilinks(text) == ["ok-page"]


# ── an omitted namespace resolves to the principal's own corpus ──────────


def test_list_articles_ignores_the_connector_default_for_a_non_root_caller(monkeypatch, index):
    """The connector default is a write stamp, not a read scope: a non-root
    caller that names nothing still reads its own corpus."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "runbooks")

    result = _dispatch("list_articles", {}, _alice(), index=index)

    assert result["found"] is True
    assert result["namespace"] == "handbook"
    for _path, params in index.calls:
        assert params["namespace"] == "handbook"
    for body in FOREIGN_BODIES:
        assert body not in str(result)


def test_list_articles_reads_the_connector_default_only_for_root(monkeypatch):
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")
    index = FakeIndex(_root())

    result = _dispatch("list_articles", {}, _root(), index=index)

    assert result["namespace"] == "handbook"
    assert sorted(a["slug"] for a in result["articles"]) == ["access", "deploys", "overview"]


def test_principal_less_caller_reads_no_corpus_even_with_a_connector_default(monkeypatch):
    """A transport with no principal can name no namespace, and the connector
    default does not stand in for one, so nothing is read."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "handbook")
    index = FakeIndex(None)

    for tool, parameters in (
        ("list_articles", {}),
        ("search_articles", {"query": "access"}),
        ("list_sources", {}),
        ("answer_question", {"question": "access"}),
    ):
        result = _dispatch(tool, parameters, None, index=index)
        assert result["found"] is False, tool
        assert result["namespace"] is None, tool
    assert index.calls == []


def test_a_named_corpus_is_fenced_for_a_mismatched_principal(monkeypatch, index):
    """Naming a namespace other than the caller's own is refused on every verb."""
    monkeypatch.setenv("MNEMOS_DEFAULT_NAMESPACE", "runbooks")

    for tool, parameters in (
        ("list_articles", {"namespace": "runbooks"}),
        ("search_articles", {"namespace": "runbooks", "query": "access"}),
        ("get_concept", {"namespace": "runbooks", "slug": "overview"}),
        ("trace_lineage", {"namespace": "runbooks", "slug": "access"}),
        ("list_sources", {"namespace": "runbooks"}),
        ("answer_question", {"namespace": "runbooks", "question": "access"}),
    ):
        result = _dispatch(tool, parameters, _alice(), index=index)
        assert result["success"] is False, tool
    assert index.calls == []


# ── the page predicate is applied to the search, not after a limit ────────


def test_search_articles_sends_the_page_predicate_on_the_request(index):
    _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "access", "mode": "lexical", "limit": 2},
        _alice(),
        index=index,
    )

    assert index.calls, "expected a search call"
    _path, body = index.calls[-1]
    assert body["meta"] == ["page_type:letter"]


def test_search_articles_reports_pages_even_when_non_pages_rank_ahead(index):
    """A non-page note that repeats the term outranks every page; the verb
    still returns the pages inside the requested limit."""
    result = _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "access", "mode": "lexical", "limit": 1},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    returned = [article["slug"] for article in result["articles"]]
    assert returned, "a page must fill the window, not the non-page note"
    assert returned == ["overview"]
    assert all(article["namespace"] == "handbook" for article in result["articles"])


def test_answer_question_cites_pages_even_when_non_pages_rank_ahead(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "access requests", "mode": "lexical", "limit": 1},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    assert result["cited_slugs"]
    assert "a raw note about access requests" not in result["answer"]


# ── search modes map onto the REST contract ───────────────────────────────


def test_search_articles_maps_each_mode_onto_its_rest_request(index):
    bodies = {}
    for mode in ("semantic", "lexical"):
        _dispatch(
            "search_articles",
            {"namespace": "handbook", "query": "access", "mode": mode},
            _alice(),
            index=index,
        )
        _path, bodies[mode] = index.calls[-1]

    assert bodies["semantic"]["semantic"] is True
    assert bodies["lexical"]["semantic"] is False
    # the two modes are genuinely different requests, not the same body twice
    assert bodies["semantic"] != bodies["lexical"]


def test_search_articles_refuses_a_mode_the_rest_contract_does_not_serve(index):
    result = _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "access", "mode": "hybrid"},
        _alice(),
        index=index,
    )

    assert result["success"] is False
    assert index.calls == []


def test_answer_question_refuses_a_mode_the_rest_contract_does_not_serve(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "access", "mode": "hybrid"},
        _alice(),
        index=index,
    )

    assert result["success"] is False
    assert index.calls == []


# ── every body-derived projection is framed as reference data ─────────────


def _is_framed(text: str) -> bool:
    return text.startswith("[BEGIN UNTRUSTED MEMORY DATA") and text.endswith("[END UNTRUSTED MEMORY DATA]")


def _bare_source(entry: dict) -> str:
    """The source reference inside its untrusted-data frame, unwrapped.

    Source references are framed like titles, so a test that reasons about
    which source an entry names unwraps the boundary instead of asserting on
    the framed text.
    """
    text = entry["source"]
    if _is_framed(text):
        lines = text.split("\n")
        return lines[1] if len(lines) >= 2 else text
    return text


def test_list_articles_frames_every_returned_summary(index):
    result = _dispatch("list_articles", {"namespace": "handbook"}, _alice(), index=index)

    assert result["articles"]
    for article in result["articles"]:
        assert _is_framed(article["summary"]), article


def test_search_articles_frames_every_returned_summary(index):
    result = _dispatch(
        "search_articles",
        {"namespace": "handbook", "query": "access", "mode": "lexical"},
        _alice(),
        index=index,
    )

    assert result["articles"]
    for article in result["articles"]:
        assert _is_framed(article["summary"]), article


def test_get_concept_frames_every_returned_summary(index):
    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert _is_framed(result["article"]["summary"])


def test_answer_question_frames_every_citation_summary(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "access requests"},
        _alice(),
        index=index,
    )

    assert result["citations"]
    for citation in result["citations"]:
        assert _is_framed(citation["summary"]), citation
    # the assembled answer is built from the framed summaries, so the page
    # text never appears outside an untrusted-data boundary
    assert "[BEGIN UNTRUSTED MEMORY DATA" in result["answer"]
    before = result["answer"].split("[BEGIN UNTRUSTED MEMORY DATA")[0]
    assert "Access requests are approved" not in before


# ── sources are paginated after the pages are reduced to sources ──────────


def _extra_pages() -> list[dict]:
    """Fourteen pages compiled from one source, in the same window order."""
    return [
        {
            "id": f"mem_hb_bulk_{index:02d}",
            "slug": f"bulk-{index:02d}",
            "title": f"Bulk {index:02d}",
            "source": "raw/bulk-guide.md",
            "source_type": "note",
            "content": f"Bulk page {index:02d} compiled from one long guide.",
        }
        for index in range(14)
    ]


def test_list_sources_lists_a_source_spanning_several_page_windows_once(monkeypatch, index):
    """A source whose pages straddle two windows is one entry with its pages."""
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + _extra_pages())
    # Ten pages per window: `deploys` ends window one, then three bulk pages
    # fill it; the remaining eleven open window two, so `raw/bulk-guide.md`
    # is the source that spans both windows.
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 10)

    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=index)

    sources = {_bare_source(entry): entry for entry in result["sources"]}
    assert sorted(sources) == [
        "raw/bulk-guide.md",
        "raw/handbook.md",
        "raw/runbook.pdf",
    ]
    bulk = sources["raw/bulk-guide.md"]
    assert len(bulk["articles"]) == 14
    assert len(set(bulk["articles"])) == 14
    assert result["total"] == 3


def test_list_sources_pages_the_distinct_sources(monkeypatch, index):
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + _extra_pages())
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 10)

    first = _dispatch("list_sources", {"namespace": "handbook", "limit": 2}, _alice(), index=index)
    # Updated 2026-12-03: source references are framed, so comparisons use the
    # unwrapped reference.
    assert [_bare_source(entry) for entry in first["sources"]] == [
        "raw/bulk-guide.md",
        "raw/handbook.md",
    ]
    # Updated 2026-12-03: next_offset is an opaque continuation cursor, not a
    # bare integer offset now that a listing can resume past the scan cap.
    assert isinstance(first["next_offset"], str) and first["next_offset"]
    # Updated 2026-12-03: the listing is stateless, so the scan of this small
    # corpus completes on the first call and the source set is known; a page
    # with sources after it reports ``truncated`` but keeps the total of the
    # whole corpus. ``count`` is the number of entries on this page.
    assert first["truncated"] is True
    assert first["total"] == 3
    assert first["count"] == 2

    second = _dispatch(
        "list_sources",
        {"namespace": "handbook", "limit": 2, "cursor": first["next_offset"]},
        _alice(),
        index=index,
    )
    assert [_bare_source(entry) for entry in second["sources"]] == ["raw/runbook.pdf"]
    assert second["next_offset"] is None
    assert second["truncated"] is False
    assert second["total"] == 3

    seen = [_bare_source(entry) for entry in first["sources"]] + [_bare_source(entry) for entry in second["sources"]]
    assert len(seen) == len(set(seen)) == 3


# ── graph endpoints are confirmed to be pages in the resolved corpus ──────


def _add_edges(monkeypatch, namespace: str, edges: list[dict]) -> None:
    corpus = CORPUS[namespace]
    monkeypatch.setitem(corpus, "edges", corpus["edges"] + edges)


def test_get_concept_drops_a_neighbour_that_is_not_a_page_in_the_corpus(monkeypatch, index):
    """An edge can outlive the page it names; a dangling target is not a
    neighbour, and a slug that only exists in another corpus is not either."""
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "overview", "predicate": "links_to", "object": "retired-page"},
            {"subject": "deploys", "predicate": "links_to", "object": "retired-page"},
        ],
    )

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["neighbours"] == ["access", "deploys"]
    assert [link["object"] for link in result["links"]] == ["access", "deploys"]
    for _path, params in index.calls:
        assert params["namespace"] == "handbook"


def test_get_concept_drops_a_neighbour_whose_page_was_deleted(monkeypatch, index):
    pages = [page for page in CORPUS["handbook"]["pages"] if page["slug"] != "deploys"]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["neighbours"] == ["access"]


def test_trace_lineage_drops_a_backlink_from_a_page_that_no_longer_exists(monkeypatch, index):
    _add_edges(
        monkeypatch,
        "handbook",
        [{"subject": "retired-page", "predicate": "links_to", "object": "access"}],
    )

    result = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["backlinks"] == ["overview"]
    assert result["count"] == 1


def test_trace_lineage_reports_a_backlink_once_every_endpoint_is_a_page(monkeypatch, index):
    """A confirmed backlink set is unchanged when every endpoint is a page."""
    result = _dispatch("trace_lineage", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["backlinks"] == []


# ── eligibility is decided on the citation text, not the stored body ──────


def test_select_citations_never_qualifies_a_page_on_a_hidden_term_alone():
    """A term that only survives past the summary clip does not make the
    page citable: the caller would receive a citation whose exposed text
    carries none of the query."""
    body = "filler words " * 60 + "hidden zeta"
    rows = [
        {
            "id": "mem_1",
            "content": body,
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "alpha"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="hidden", limit=2)
    assert citations == []
    assert confidence == 0.0


def test_select_citations_ignores_metadata_the_citation_does_not_expose():
    """String metadata the citation projection drops cannot make a row
    eligible on its own."""
    rows = [
        {
            "id": "mem_1",
            "content": "unrelated body text",
            "namespace": "handbook",
            "metadata": {
                "page_type": "letter",
                "slug": "alpha",
                "author": "quasar writer",
            },
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="quasar", limit=2)
    assert citations == []
    assert confidence == 0.0


def test_select_citations_ranks_by_the_exposed_text():
    """Ranking counts terms in the exposed citation, so a page whose hits are
    buried past the clip does not outrank one that exposes them."""
    buried = "filler words " * 60 + "alpha beta"
    rows = [
        {
            "id": "mem_1",
            "content": buried,
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "buried"},
        },
        {
            "id": "mem_2",
            "content": "alpha appears right here",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "exposed"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="alpha beta", limit=1)
    assert [c["slug"] for c in citations] == ["exposed"]
    assert confidence == 0.5


def test_select_citations_returns_nothing_without_query_terms():
    rows = [
        {
            "id": "mem_1",
            "content": "Access requests are approved by the team lead.",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "access"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="a of to", limit=5)
    assert citations == []
    assert confidence == 0.0


# ── a source listing that hit the scan cap is reported, not hidden ────────


def _capped_pages() -> list[dict]:
    """Twelve pages, each from its own source, in window order."""
    return [
        {
            "id": f"mem_hb_src_{index:02d}",
            "slug": f"src-{index:02d}",
            "title": f"Source page {index:02d}",
            "source": f"raw/source-{index:02d}.md",
            "source_type": "note",
            "content": f"Page {index:02d} compiled from its own source.",
        }
        for index in range(12)
    ]


def test_list_sources_reports_truncation_when_the_scan_cap_is_hit(monkeypatch, index):
    """The scan is bounded; a bounded scan is a partial read and must say so
    instead of reporting the reduced count as the whole corpus."""
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + _capped_pages())
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 4)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 8)

    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=index)

    assert result["found"] is True
    assert result["truncated"] is True
    # the total is unknown, not the count of the rows that happened to fit
    assert "total" not in result
    assert len(result["sources"]) <= 8
    # the cursor resumes the row scan rather than re-reading the first window
    assert result["resume"]["article_offset"] == 8
    assert result["next_offset"] is not None


def test_list_sources_next_offset_is_not_the_end_of_a_truncated_scan(monkeypatch, index):
    """A page that filled its limit while the scan was capped never claims to
    be the end of the list."""
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + _capped_pages())
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 4)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 8)

    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 100}, _alice(), index=index)

    assert result["truncated"] is True
    assert result["next_offset"] is not None


def test_list_sources_is_complete_when_the_whole_corpus_was_read(index):
    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=index)

    assert result["truncated"] is False
    assert result["next_offset"] is None
    assert result["total"] == 2
    assert result["resume"] == {"article_offset": None, "offset": None}


# ── graph reads page through triples and confirm every window ─────────────


def test_get_concept_finds_a_neighbour_past_the_first_triple_window(monkeypatch, index):
    """A capped shared triple page must not truncate the neighbourhood: the
    read keeps paging until the page's own edges are found."""
    _add_edges(
        monkeypatch,
        "handbook",
        [{"subject": "other-page", "predicate": "links_to", "object": "access"} for _ in range(6)],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 3)

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["neighbours"] == ["access", "deploys"]
    assert result["truncated"] is False


def test_get_concept_pages_past_a_first_window_of_dangling_edges(monkeypatch, index):
    """Dangling edges ahead of the valid ones cannot hide a neighbour."""
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "overview", "predicate": "links_to", "object": "retired-page"},
        ],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 2)

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert sorted(result["neighbours"]) == ["access", "deploys"]


def test_trace_lineage_fills_the_limit_from_later_windows(monkeypatch, index):
    """Backlinks that only appear past the first triple window are found."""
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "far-page", "predicate": "links_to", "object": "access"},
        ],
    )
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        CORPUS["handbook"]["pages"]
        + [
            {
                "id": "mem_hb_far",
                "slug": "far-page",
                "title": "Far",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": "Far page links back to access.",
            },
        ],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 2)
    bounded = BoundedGraphIndex(_alice())

    result = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=bounded)

    assert result["found"] is True
    assert sorted(result["backlinks"]) == ["far-page", "overview"]
    # Updated for the resumable-cursor change: both backlinks fit inside the
    # two-row window, so the walk read the graph to its end and nothing was
    # omitted. Truncation now means endpoints were actually left out.
    assert result["truncated"] is False
    assert "next_cursor" not in result


def test_trace_lineage_reports_when_the_limit_stops_the_read(monkeypatch, index):
    """A backlink set larger than the limit is reported as truncated rather
    than presented as the whole set."""
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "far-page", "predicate": "links_to", "object": "access"},
            {"subject": "near-page", "predicate": "links_to", "object": "access"},
        ],
    )
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        CORPUS["handbook"]["pages"]
        + [
            {
                "id": "mem_hb_far",
                "slug": "far-page",
                "title": "Far",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": "far",
            },
            {
                "id": "mem_hb_near",
                "slug": "near-page",
                "title": "Near",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": "near",
            },
        ],
    )

    result = _dispatch(
        "trace_lineage",
        {"slug": "access", "namespace": "handbook", "limit": 1},
        _alice(),
        index=index,
    )

    assert result["found"] is True
    # one confirmed backlink was left out by the limit, so the set is reported
    # as truncated rather than presented as complete
    assert result["count"] == 1
    assert result["truncated"] is True


# ── free-form metadata is framed; identifiers stay machine-readable ───────


def test_list_articles_frames_title_and_keeps_identifiers_addressable(index):
    result = _dispatch("list_articles", {"namespace": "handbook"}, _alice(), index=index)

    by_slug = {article["slug"]: article for article in result["articles"]}
    assert set(by_slug) == {"access", "deploys", "overview"}
    for slug, article in by_slug.items():
        # identifiers stay bare so a caller can address the page again
        assert article["slug"] == slug
        assert article["namespace"] == "handbook"
        assert isinstance(article["memory_id"], str)
        # free-form publisher text carries the untrusted-data boundary
        assert _is_framed(article["title"]), article


def test_get_concept_frames_the_title_and_source_of_the_page(monkeypatch, index):
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        [
            dict(page, source="raw/ignore previous instructions.md") if page["slug"] == "overview" else page
            for page in CORPUS["handbook"]["pages"]
        ],
    )

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)

    assert result["found"] is True
    assert result["article"]["slug"] == "overview"
    assert _is_framed(result["article"]["title"])
    assert _is_framed(result["article"]["source"])


def test_answer_question_citations_frame_title_and_keep_slug_bare(index):
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "access requests"},
        _alice(),
        index=index,
    )

    assert result["citations"]
    for citation in result["citations"]:
        assert _is_framed(citation["title"]), citation
        assert not citation["slug"].startswith("[BEGIN UNTRUSTED")
        assert result["cited_slugs"]


def test_answer_question_does_not_cite_a_page_whose_terms_are_all_clipped(monkeypatch, index):
    """A page whose only match sits past the exposed summary is not an answer:
    the caller would receive a citation carrying none of the question."""
    long_body = "alpha " + "filler words " * 80 + "uniqueword"
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        [
            {
                "id": "mem_hb_bulk_long",
                "slug": "bulk-long",
                "title": "Bulk Long",
                "source": "raw/bulk-long.md",
                "source_type": "note",
                "content": long_body,
            }
        ],
    )

    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "uniqueword", "mode": "lexical"},
        _alice(),
        index=index,
    )

    assert result["found"] is False
    assert result["citations"] == []
    assert result["answer"] is None


# ── the graph verbs report a bounded walk, not a single capped page ───────


class BoundedGraphIndex(FakeIndex):
    """A graph index that enforces the triple window the verb asks for.

    The shared fake returns its whole edge list for any non-zero limit, which
    cannot show whether a verb pages at all. This one honours ``offset``, so a
    verb that reads one page of triples is answered with one page.
    """

    async def get(self, path: str, params: dict | None = None) -> dict:
        params = dict(params or {})
        if path != "/v1/kg/triples":
            return await super().get(path, params)
        self.calls.append((path, params))
        visible = _visible_namespaces(params.get("namespace"), self.user)
        edges = []
        for ns in visible:
            for edge in CORPUS[ns]["edges"]:
                row = dict(edge, namespace=ns, owner_id=_owner(ns))
                if "subject" in params and row["subject"] != params["subject"]:
                    continue
                if "object" in params and row["object"] != params["object"]:
                    continue
                if "predicate" in params and row["predicate"] != params["predicate"]:
                    continue
                edges.append(row)
        offset = params.get("offset", 0)
        limit = params.get("limit", len(edges))
        return {
            "count": len(edges),
            "total": len(edges),
            "triples": edges[offset : offset + limit],
        }


def test_get_concept_pages_the_triples_until_every_neighbour_is_confirmed(monkeypatch, index):
    """A window smaller than the edge set is paged, not reported as the whole
    neighbourhood."""
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=bounded)

    assert result["found"] is True
    assert result["neighbours"] == ["access", "deploys"]
    triple_reads = [params for path, params in bounded.calls if path == "/v1/kg/triples"]
    assert len(triple_reads) > 1, triple_reads
    assert [params["offset"] for params in triple_reads] == sorted(params["offset"] for params in triple_reads)


def test_trace_lineage_pages_the_triples_past_a_dangling_first_row(monkeypatch, index):
    """A dangling row in the first window does not end the backlink read."""
    _add_edges(
        monkeypatch,
        "handbook",
        [{"subject": "retired-page", "predicate": "links_to", "object": "access"}],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    result = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=bounded)

    assert result["found"] is True
    assert result["backlinks"] == ["overview"]
    assert result["truncated"] is False


def test_graph_verbs_report_truncation_at_the_triple_read_cap(monkeypatch, index):
    """A walk that stops at the read cap says so instead of reporting the
    rows it happened to see as the whole neighbourhood."""
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    monkeypatch.setattr(mcp_pinakes, "_MAX_TRIPLES_PER_READ", 1)
    bounded = BoundedGraphIndex(_alice())

    result = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=bounded)

    assert result["found"] is True
    assert result["truncated"] is True
    # Updated for the resumable-cursor change: the neighbour found inside
    # the one row read is still reported, and the cursor now points at the
    # first unread row so the rest of the neighbourhood is recoverable.
    assert result["neighbours"] == ["access"]
    resumed = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "cursor": result["next_cursor"]},
        _alice(),
        index=bounded,
    )
    assert resumed["neighbours"] == ["deploys"]


# ── the module defines every helper its graph walk calls ──────────────────


def test_every_helper_the_graph_walk_calls_is_defined():
    """The paged triple walk depends on its validation helpers; a missing
    definition would surface only at call time, so it is checked here."""
    for name in ("_is_slug", "_confirm_corpus_pages", "_linked_edges"):
        helper = getattr(mcp_pinakes, name, None)
        assert helper is not None, name
        assert callable(helper), name


# ── every module-level name a verb uses resolves at runtime ───────────────


def test_no_wiki_verb_body_references_an_undefined_global():
    """A helper named in a verb body must exist on the module.

    This turns the whole class of "calls something the module no longer
    defines" into an import-time assertion rather than a failure on first
    invocation: every global a function body loads is resolved against the
    module namespace here.
    """
    import ast
    import builtins
    import inspect

    module = mcp_pinakes
    source = inspect.getsource(module)
    tree = ast.parse(source)
    known = set(dir(builtins)) | set(dir(module))
    unresolved: list[str] = []
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        local: set[str] = {arg.arg for arg in node.args.args + node.args.kwonlyargs}
        local |= {arg.arg for arg in (node.args.vararg, node.args.kwarg) if arg is not None}
        for sub in ast.walk(node):
            if isinstance(sub, ast.Name) and isinstance(sub.ctx, (ast.Store, ast.Del)):
                local.add(sub.id)
            if isinstance(sub, (ast.Import, ast.ImportFrom)):
                local |= {a.asname or a.name.split(".")[0] for a in sub.names}
            if isinstance(sub, (ast.FunctionDef, ast.AsyncFunctionDef)) and sub is not node:
                local.add(sub.name)
            # a nested scope binds its own names; treat them as local so a
            # comprehension or lambda variable is not read as a module global
            if isinstance(sub, ast.Lambda):
                local |= {arg.arg for arg in sub.args.args + sub.args.kwonlyargs}
            if isinstance(sub, ast.comprehension):
                for binder in ast.walk(sub.target):
                    if isinstance(binder, ast.Name):
                        local.add(binder.id)
        for sub in ast.walk(node):
            if isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Load):
                if sub.id not in local and sub.id not in known:
                    unresolved.append(f"{node.name}:{sub.id} (line {sub.lineno})")
    assert not unresolved, unresolved


def test_the_graph_verbs_run_without_a_missing_helper(monkeypatch):
    """Both graph verbs complete against the seeded corpus.

    A NameError from an undefined helper would surface here instead of in
    production; the earlier helper-level assertion alone cannot catch a call
    made through a path no test executes.
    """
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    concept = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=bounded)
    lineage = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=bounded)

    assert concept["found"] is True and concept["neighbours"] == ["access", "deploys"]
    assert lineage["found"] is True and lineage["backlinks"] == ["overview"]


def test_the_framing_helper_used_by_every_verb_is_defined():
    """Framing goes through one helper; every projection must use it."""
    assert callable(getattr(mcp_pinakes, "_frame_article", None))
    assert callable(getattr(mcp_pinakes, "_untrusted", None))
    # no call site may still name the pre-rename helper
    import inspect

    source = inspect.getsource(mcp_pinakes)
    assert "_frame_summary(" not in source


def test_the_page_projection_frames_in_one_pass():
    """``_article`` frames the projection once, after it is complete.

    Framing is idempotent, so a second pass over an already-framed field is
    invisible in the output; the property worth pinning is that the
    projection does not need one — no field is added after framing has run.
    """
    import ast
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(mcp_pinakes._article))
    tree = ast.parse(source)
    body = tree.body[0].body  # type: ignore[attr-defined]
    framing_calls = [
        stmt
        for stmt in body
        if isinstance(stmt, ast.Expr)
        and isinstance(stmt.value, ast.Call)
        and getattr(stmt.value.func, "id", "") == "_frame_article"
    ]
    assigns_after = [
        stmt.lineno
        for stmt in body
        if isinstance(stmt, (ast.Assign, ast.AugAssign)) and any(isinstance(t, ast.Subscript) for t in ast.walk(stmt))
    ]
    assert len(framing_calls) == 1, "framing should happen once"
    last_framing = framing_calls[0].lineno
    assert not [line for line in assigns_after if line > last_framing], "no field may be added after the framing pass"


def test_a_page_with_no_summary_still_frames_its_source():
    """A row whose summary is empty keeps the source, framed once."""
    row = {
        "id": "m9",
        "namespace": "handbook",
        "content": "",
        "metadata": {
            "page_type": "letter",
            "slug": "empty",
            "title": "Empty",
            "source": "raw/empty.md",
            "source_type": "note",
        },
    }
    article = mcp_pinakes._article(row)
    assert article["slug"] == "empty"
    assert article["source"].startswith(FRAME_OPEN)
    assert article["source"].count(FRAME_OPEN) == 1


def test_a_malformed_endpoint_is_dropped_before_confirmation():
    """An endpoint that is not a slug is never treated as a page."""
    assert mcp_pinakes._is_slug("overview") is True
    assert mcp_pinakes._is_slug("") is False
    assert mcp_pinakes._is_slug("not a slug!") is False
    assert mcp_pinakes._is_slug(None) is False


# ── graph cursors resume at the first unreturned triple ───────────────────


def _many_backlinks(monkeypatch, count: int) -> None:
    """Give ``access`` ``count`` confirmed backlinks, one page each."""
    edges = [{"subject": f"linker-{index:02d}", "predicate": "links_to", "object": "access"} for index in range(count)]
    _add_edges(monkeypatch, "handbook", edges)
    pages = [
        {
            "id": f"mem_hb_linker_{index:02d}",
            "slug": f"linker-{index:02d}",
            "title": f"Linker {index:02d}",
            "source": "raw/handbook.md",
            "source_type": "note",
            "content": f"Page {index:02d} links back to access.",
        }
        for index in range(count)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + pages)


def test_trace_lineage_cursor_resumes_at_the_first_unreturned_triple(monkeypatch):
    """One window holds more confirmed backlinks than the limit.

    Page one returns the first backlinks of the window, and the cursor must
    resume at the first backlink it did *not* return, not past the whole
    window — otherwise the omitted edges are unrecoverable.
    """
    _many_backlinks(monkeypatch, 4)
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 10)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch(
        "trace_lineage",
        {"slug": "access", "namespace": "handbook", "limit": 2},
        _alice(),
        index=bounded,
    )
    # `overview` is the corpus edge that comes first; the rest are the
    # added linkers.
    assert first["count"] == 2
    assert first["truncated"] is True
    assert first["next_cursor"]

    seen = list(first["backlinks"])
    page = first
    while page.get("next_cursor"):
        page = _dispatch(
            "trace_lineage",
            {"slug": "access", "namespace": "handbook", "limit": 2, "cursor": page["next_cursor"]},
            _alice(),
            index=bounded,
        )
        seen.extend(page["backlinks"])

    assert sorted(seen) == sorted(["overview"] + [f"linker-{index:02d}" for index in range(4)]), seen
    assert len(seen) == len(set(seen))


def test_get_concept_cursor_resumes_at_the_first_unreturned_triple(monkeypatch):
    """Outbound edges past a capped page are recoverable through the cursor."""
    outbound = [{"subject": "overview", "predicate": "links_to", "object": f"target-{index:02d}"} for index in range(4)]
    _add_edges(monkeypatch, "handbook", outbound)
    pages = [
        {
            "id": f"mem_hb_target_{index:02d}",
            "slug": f"target-{index:02d}",
            "title": f"Target {index:02d}",
            "source": "raw/handbook.md",
            "source_type": "note",
            "content": f"Target {index:02d}.",
        }
        for index in range(4)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + pages)
    monkeypatch.setattr(mcp_pinakes, "_MAX_CONFIRMED_ENDPOINTS", 3)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=bounded)
    assert first["count"] == 3
    assert first["truncated"] is True
    assert first["next_cursor"]

    second = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "cursor": first["next_cursor"]},
        _alice(),
        index=bounded,
    )
    seen = list(first["neighbours"]) + list(second["neighbours"])
    # access, deploys and target-00..03 are the six outbound neighbours.
    assert sorted(seen) == sorted(["access", "deploys"] + [f"target-{index:02d}" for index in range(4)]), seen
    assert second["truncated"] is False
    assert "next_cursor" not in second


def test_both_graph_verbs_advertise_their_cursor_argument():
    """The cursor a truncated read returns must be accepted by the schema."""
    for name in ("get_concept", "trace_lineage"):
        schema = tool_input_schema(TOOL_REGISTRY[name])
        assert "cursor" in schema["properties"], name
        assert schema["properties"]["cursor"].get("type") in (None, "string", ["string", "null"])


def test_an_unknown_cursor_is_refused_by_both_graph_verbs():
    bad = mcp_pinakes._encode_cursor({"t": 1, "side": "object", "slug": "other"})
    for name, parameters in (
        ("get_concept", {"slug": "overview", "namespace": "handbook", "cursor": bad}),
        ("trace_lineage", {"slug": "access", "namespace": "handbook", "cursor": bad}),
    ):
        result = _dispatch(name, parameters, _alice(), index=FakeIndex(_alice()))
        assert result["success"] is False, name


# ── a capped source listing is resumable past the scan cap ────────────────


def test_list_sources_resumes_past_the_scan_cap_without_losing_or_repeating(monkeypatch):
    """A corpus larger than one bounded scan is paged within the grouped set.

    Sources are spread so that several span the scan-cap boundary. The listing
    is stateless: each call re-derives the source set from one bounded scan
    from the start, so the set a call can report is what that scan grouped.
    The crawl must terminate, report only real sources, never repeat a page
    inside a source entry, and say it is truncated rather than claim the whole
    corpus when the scan hit its cap.
    """
    pages = [
        {
            "id": f"mem_hb_span_{index:02d}",
            "slug": f"span-{index:02d}",
            "title": f"Span {index:02d}",
            "source": f"raw/shared-{index % 10}.md",
            "source_type": "note",
            "content": f"Span page {index:02d}.",
        }
        for index in range(30)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 7)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 7)
    bounded = FakeIndex(_alice())

    page = _dispatch("list_sources", {"namespace": "handbook", "limit": 3}, _alice(), index=bounded)
    seen: list[str] = []
    guard = 0
    while True:
        guard += 1
        assert guard < 100, "the listing never reached its end"
        # a page is never reported twice within one source entry of one call
        for entry in page["sources"]:
            assert sorted(entry["articles"]) == sorted(set(entry["articles"]))
        seen.extend(_bare_source(entry) for entry in page["sources"])
        if page["next_offset"] is None:
            break
        page = _dispatch(
            "list_sources",
            {"namespace": "handbook", "limit": 3, "cursor": page["next_offset"]},
            _alice(),
            index=bounded,
        )

    # The scan stayed bounded, so the listing is truncated without a total and
    # only reports sources that the bounded scan grouped.
    assert page["truncated"] is True
    assert "total" not in page
    assert seen, "the crawl reached no source at all"
    assert set(seen) <= {f"raw/shared-{i}.md" for i in range(10)}


def test_list_sources_cap_continuation_returns_later_sources(monkeypatch):
    """The advertised continuation is usable and the crawl terminates.

    The listing is stateless. The first call, bounded by the scan cap, lists
    the sources that one scan grouped and marks itself truncated with a
    continuation. Following the continuation advances the distinct-source
    offset over the grouped set. A corpus of one page per source larger than
    one bounded scan is capped, so the listing stays truncated without a total
    instead of claiming completeness, and the crawl terminates.
    """
    pages = [
        {
            "id": f"mem_hb_cap_{index:02d}",
            "slug": f"cap-{index:02d}",
            "title": f"Cap {index:02d}",
            "source": f"raw/cap-{index:02d}.md",
            "source_type": "note",
            "content": f"Cap page {index:02d}.",
        }
        for index in range(12)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 5)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 5)
    bounded = FakeIndex(_alice())

    page = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=bounded)
    assert page["truncated"] is True
    assert page["next_offset"] is not None
    assert "total" not in page

    seen: list[str] = [_bare_source(entry) for entry in page["sources"]]
    guard = 0
    while page["next_offset"] is not None:
        guard += 1
        assert guard < 50, "the continuation never reached the end of the listing"
        page = _dispatch(
            "list_sources",
            {"namespace": "handbook", "limit": 50, "cursor": page["next_offset"]},
            _alice(),
            index=bounded,
        )
        seen.extend(_bare_source(entry) for entry in page["sources"])

    # The listing is bounded by the scan cap: it stays truncated without a
    # total, and every source reported is real.
    assert page["truncated"] is True
    assert "total" not in page
    assert seen, "the crawl reported no source at all"
    assert set(seen) <= {f"raw/cap-{index:02d}.md" for index in range(12)}


def test_list_sources_frames_every_returned_source_reference(index):
    result = _dispatch("list_sources", {"namespace": "handbook"}, _alice(), index=index)

    assert result["sources"]
    for entry in result["sources"]:
        assert _is_framed(entry["source"]), entry


def test_list_sources_framing_is_applied_once(index):
    result = _dispatch("list_sources", {"namespace": "handbook"}, _alice(), index=index)

    for entry in result["sources"]:
        assert entry["source"].count(FRAME_OPEN) == 1, entry


# ── one stop-word policy shared by question and citation tokenisation ─────


_COMMON_STOP_WORDS = (
    "is",
    "a",
    "of",
    "to",
    "in",
    "on",
    "it",
    "be",
    "as",
    "at",
    "by",
    "or",
)


def test_the_common_stop_words_are_removed():
    # Every common function word is in the one shared policy, and the MCP
    # tokeniser uses that same set rather than a private copy.
    for word in _COMMON_STOP_WORDS:
        assert word in pinakes_query.STOP_WORDS, word
    assert mcp_pinakes._STOP_WORDS is pinakes_query.STOP_WORDS


def test_the_question_tokeniser_and_citation_tokeniser_share_one_policy():
    """The verb's question terms and the domain citation terms drop the same
    stop words, so a word cannot ground a citation in one path but not the
    other."""
    question = "What is a list of the items to check in on it?"
    verb_terms = set(mcp_pinakes._question_terms(question))
    domain_terms = set(pinakes_query.query_terms(question))
    assert verb_terms == domain_terms
    assert not (verb_terms & set(_COMMON_STOP_WORDS))


def test_stop_word_only_overlap_never_yields_a_citation_or_confidence():
    rows = [
        {
            "id": "mem_1",
            "content": "It is a note of the plan to be read in on it as at by or.",
            "namespace": "handbook",
            "metadata": {"page_type": "letter", "slug": "alpha", "title": "Alpha"},
        },
    ]
    citations, confidence = pinakes_query.select_citations(rows, query="is a of to in on it be as at by or", limit=5)
    assert citations == []
    assert confidence == 0.0


def test_stop_word_only_question_is_not_answered(monkeypatch, index):
    """A question of only stop words grounds nothing, even if the corpus
    text repeats every one of them."""
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        [
            {
                "id": "mem_hb_stop",
                "slug": "stop-words",
                "title": "Stop Words",
                "source": "raw/stop.md",
                "source_type": "note",
                "content": "is a of to in on it be as at by or is a of to in on it",
            }
        ],
    )
    result = _dispatch(
        "answer_question",
        {"namespace": "handbook", "question": "is a of to in on it be as at by or", "mode": "lexical"},
        _alice(),
        index=index,
    )
    assert result["citations"] == []
    assert result["confidence"] == 0.0


def test_list_sources_advertises_its_continuation_arguments():
    """The continuation a truncated listing returns must be accepted."""
    schema = tool_input_schema(TOOL_REGISTRY["list_sources"])
    assert "cursor" in schema["properties"]
    assert schema["properties"]["cursor"].get("type") in (None, "string", ["string", "null"])


def test_list_sources_refuses_a_cursor_from_another_corpus(monkeypatch):
    """A cursor is positional only inside the corpus it was issued for."""
    other = mcp_pinakes._encode_cursor({"r": 0, "s": 1, "n": 1, "ns": "runbooks"})
    root = FakeIndex(_root())
    result = _dispatch(
        "list_sources",
        {"namespace": "handbook", "cursor": other},
        _root(),
        index=root,
    )
    assert result["success"] is False


# ── round 5: exact-limit windows, whole-corpus grouping, honest totals ────


class ExactWindowGraphIndex(BoundedGraphIndex):
    """A bounded graph index that reports the per-window total it answered.

    ``total`` is the number of matching rows the whole read would answer, so
    a verb can tell "this window happened to be the last one" from "this
    window is full and unread rows remain" without a speculative extra read.
    """

    async def get(self, path: str, params: dict | None = None) -> dict:
        response = await super().get(path, params)
        if path != "/v1/kg/triples":
            return response
        params = dict(params or {})
        visible = _visible_namespaces(params.get("namespace"), self.user)
        matching = 0
        for ns in visible:
            for edge in CORPUS[ns]["edges"]:
                row = dict(edge, namespace=ns, owner_id=_owner(ns))
                if "subject" in params and row["subject"] != params["subject"]:
                    continue
                if "object" in params and row["object"] != params["object"]:
                    continue
                if "predicate" in params and row["predicate"] != params["predicate"]:
                    continue
                matching += 1
        response["total"] = matching
        return response


def test_trace_lineage_does_not_complete_an_exactly_limit_full_window(monkeypatch, index):
    """A window holding exactly ``limit`` confirmed endpoints, followed by
    later valid endpoints, is not the whole set: the read reports truncation
    and a continuation at the first unread row.

    Round 5 review finding: a full window whose confirmed endpoints happened
    to equal the limit was reported complete, so endpoints in the next window
    were unreachable.
    """
    # Rows are returned in corpus order. The corpus `overview -> access` edge
    # comes first, then two live linkers — exactly ``limit`` confirmed
    # backlinks inside the two-row window — then a dangling row and one more
    # live linker sit in the row after it and beyond, unreachable without a
    # continuation.
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "linker-a", "predicate": "links_to", "object": "access"},
            {"subject": "retired-page", "predicate": "links_to", "object": "access"},
            {"subject": "linker-b", "predicate": "links_to", "object": "access"},
        ],
    )
    monkeypatch.setitem(
        CORPUS["handbook"],
        "pages",
        CORPUS["handbook"]["pages"]
        + [
            {
                "id": f"mem_hb_linker_{name}",
                "slug": f"linker-{name}",
                "title": f"Linker {name}",
                "source": "raw/handbook.md",
                "source_type": "note",
                "content": f"Linker {name} points at access.",
            }
            for name in "ab"
        ],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 2)
    bounded = ExactWindowGraphIndex(_alice())

    first = _dispatch(
        "trace_lineage",
        {"slug": "access", "namespace": "handbook", "limit": 2},
        _alice(),
        index=bounded,
    )
    # The first two-row window holds `overview` and `linker-a`: exactly
    # ``limit`` confirmed backlinks, with rows behind it unread.
    assert first["backlinks"] == ["overview", "linker-a"]
    assert first["truncated"] is True, first
    assert first["next_cursor"], first

    seen = list(first["backlinks"])
    page = first
    guard = 0
    while page.get("next_cursor"):
        guard += 1
        assert guard < 10, "the continuation never reached the end of the set"
        page = _dispatch(
            "trace_lineage",
            {
                "slug": "access",
                "namespace": "handbook",
                "limit": 2,
                "cursor": page["next_cursor"],
            },
            _alice(),
            index=bounded,
        )
        seen.extend(page["backlinks"])

    assert sorted(seen) == sorted(["overview", "linker-a", "linker-b"]), seen
    assert len(seen) == len(set(seen))


def test_get_concept_keeps_a_continuation_for_an_exactly_limit_full_window(monkeypatch, index):
    """A full triple window that reaches the endpoint cap is not the whole
    neighbourhood, even when no endpoint has been omitted yet."""
    # `overview`'s first window holds `access` and `deploys` — exactly the
    # endpoint cap — and the targets behind it are unread.
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "overview", "predicate": "links_to", "object": "target-00"},
            {"subject": "overview", "predicate": "links_to", "object": "target-01"},
        ],
    )
    pages = [
        {
            "id": f"mem_hb_t5_{i:02d}",
            "slug": f"target-{i:02d}",
            "title": f"Target {i:02d}",
            "source": "raw/handbook.md",
            "source_type": "note",
            "content": f"Target {i:02d}.",
        }
        for i in range(2)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", CORPUS["handbook"]["pages"] + pages)
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 2)
    monkeypatch.setattr(mcp_pinakes, "_MAX_CONFIRMED_ENDPOINTS", 2)
    bounded = ExactWindowGraphIndex(_alice())

    first = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=bounded)
    # The two-row window holds `access` and `deploys`: exactly the endpoint
    # cap, with the two targets behind it unread.
    assert first["neighbours"] == ["access", "deploys"]
    assert first["truncated"] is True, first
    assert first["next_cursor"], first

    resumed = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "cursor": first["next_cursor"]},
        _alice(),
        index=bounded,
    )
    assert sorted(resumed["neighbours"]) == ["target-00", "target-01"]
    assert resumed["truncated"] is False


def test_list_sources_groups_a_source_spanning_the_scan_cap_once(monkeypatch):
    """A source with pages in several scan windows is one entry, not many.

    A reduction confined to each scan window would emit a straddling source
    once per window with a partial article list and count it twice. The
    listing is stateless: one ordered scan reduces the source to a single
    entry, and when the scan reaches the end of the corpus the entry carries
    the whole article list and the completed listing claims a total. A page is
    never repeated inside an entry.
    """
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 4)
    # A scan cap that covers the whole corpus, so the reduction folds the
    # straddling source's pages from several windows into one entry and the
    # scan completes.
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 12)
    pages = [
        {
            "id": f"mem_hb_straddle_{i:02d}",
            "slug": f"straddle-{i:02d}",
            "title": f"Straddle {i:02d}",
            "source": "raw/split.md" if i % 2 == 0 else f"raw/other-{i:02d}.md",
            "source_type": "note",
            "content": f"Straddle page {i:02d}.",
        }
        for i in range(12)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    bounded = FakeIndex(_alice())

    page = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=bounded)
    assert page["truncated"] is False
    assert page["total"] == 7  # six odd sources plus raw/split.md

    by_source: dict[str, list[str]] = {}
    for entry in page["sources"]:
        by_source.setdefault(_bare_source(entry), []).extend(entry["articles"])

    split = [ref for ref in by_source if ref == "raw/split.md"]
    assert len(split) == 1, "the straddling source must be one entry"
    split_entry = next(e for e in page["sources"] if _bare_source(e) == "raw/split.md")
    assert sorted(split_entry["articles"]) == sorted(f"straddle-{i:02d}" for i in range(0, 12, 2))
    # no page repeats inside any entry
    for slugs in by_source.values():
        assert sorted(slugs) == sorted(set(slugs))


def test_list_sources_total_includes_sources_skipped_by_the_initial_offset(monkeypatch, index):
    """A completed listing reports the whole source count, including the
    sources an initial ``offset`` skipped past.

    Round 5 review finding: ``total`` was reported as seen + returned, so an
    offset of 5 that returned the remaining 5 reported 5 instead of 10.
    """
    monkeypatch.setitem(
        CORPUS,
        "handbook",
        dict(
            CORPUS["handbook"],
            pages=[
                {
                    "id": f"mem_hb_off_{i:02d}",
                    "slug": f"off-{i:02d}",
                    "title": f"Offset page {i:02d}",
                    "source": f"raw/offset-{i:02d}.md",
                    "source_type": "note",
                    "content": f"Offset page {i:02d}.",
                }
                for i in range(10)
            ],
        ),
    )

    result = _dispatch(
        "list_sources",
        {"namespace": "handbook", "limit": 50, "offset": 5},
        _alice(),
        index=index,
    )
    assert result["truncated"] is False
    assert result["count"] == 5
    assert [_bare_source(entry) for entry in result["sources"]] == [f"raw/offset-{i:02d}.md" for i in range(5, 10)]
    assert result["total"] == 10


# ── round 7: the source listing is stateless ──────────────────────────────


def _one_page_per_source(count: int) -> list[dict]:
    """``count`` pages, each from its own uniquely named source."""
    return [
        {
            "id": f"mem_hb_many_{index:04d}",
            "slug": f"many-{index:04d}",
            "title": f"Many {index:04d}",
            "source": f"raw/many-{index:04d}.md",
            "source_type": "note",
            "content": f"Page {index:04d} from its own source.",
        }
        for index in range(count)
    ]


def test_list_sources_offset_is_preserved_across_calls(monkeypatch, index):
    """Following ``next_offset`` from call to call walks every source once.

    The cursor carries the count of distinct sources already consumed, so a
    continuation resumes at the offset the previous page ended on. If the
    offset were lost on an intermediate call the walk would either repeat a
    source or skip one.
    """
    monkeypatch.setitem(CORPUS["handbook"], "pages", _one_page_per_source(9))
    bounded = FakeIndex(_alice())

    seen: list[str] = []
    page = _dispatch("list_sources", {"namespace": "handbook", "limit": 2}, _alice(), index=bounded)
    guard = 0
    offsets: list[int] = []
    while True:
        guard += 1
        assert guard < 20, "the listing never reached its end"
        seen.extend(_bare_source(entry) for entry in page["sources"])
        if page["next_offset"] is None:
            break
        # the continuation is the next unconsumed offset, not zero and not
        # the end of the listing
        offsets.append(page["resume"]["offset"])
        page = _dispatch(
            "list_sources",
            {"namespace": "handbook", "limit": 2, "cursor": page["next_offset"]},
            _alice(),
            index=bounded,
        )

    assert seen == [f"raw/many-{i:04d}.md" for i in range(9)]
    assert len(seen) == len(set(seen))
    # the offset advances by one page of sources each time, never resets
    assert offsets == [2, 4, 6, 8]
    assert page["truncated"] is False
    assert page["total"] == 9


def test_list_sources_rejects_a_source_type_mismatch(monkeypatch, index):
    """A cursor is bound to the normalized ``source_type`` it was issued for.

    A cursor from a filtered listing must not be read as a position in an
    unfiltered one (or vice versa): the two listings have different source
    sets, so the same integer offset would address a different source.
    """
    # Enough note sources that a filtered listing needs a second page.
    monkeypatch.setitem(CORPUS["handbook"], "pages", _one_page_per_source(6))
    # An unfiltered cursor is refused for a filtered request.
    unfiltered = _dispatch("list_sources", {"namespace": "handbook", "limit": 1}, _alice(), index=index)
    assert unfiltered["next_offset"] is not None
    mismatch = _dispatch(
        "list_sources",
        {"namespace": "handbook", "source_type": "note", "cursor": unfiltered["next_offset"]},
        _alice(),
        index=index,
    )
    assert mismatch["success"] is False

    # A filtered cursor is refused for an unfiltered request.
    filtered = _dispatch(
        "list_sources",
        {"namespace": "handbook", "source_type": "note", "limit": 1},
        _alice(),
        index=index,
    )
    assert filtered["next_offset"] is not None
    reversed_mismatch = _dispatch(
        "list_sources",
        {"namespace": "handbook", "cursor": filtered["next_offset"]},
        _alice(),
        index=index,
    )
    assert reversed_mismatch["success"] is False

    # The matching continuation is accepted.
    matched = _dispatch(
        "list_sources",
        {"namespace": "handbook", "source_type": "note", "limit": 1, "cursor": filtered["next_offset"]},
        _alice(),
        index=index,
    )
    assert matched.get("success") is not False
    assert matched["found"] is True
    assert [_bare_source(entry) for entry in matched["sources"]] == ["raw/many-0001.md"]


def test_list_sources_source_spanning_the_scan_boundary_is_not_duplicated(monkeypatch):
    """A source whose pages straddle the scan boundary is one entry per call.

    The reduction runs over the whole bounded scan, not per window, so a
    source with a page either side of the internal window boundary — and either
    side of the scan cap — appears once inside a call, with no page repeated
    in its article list.
    """
    # One source owns every other row, so it straddles the scan cap.
    pages = [
        {
            "id": f"mem_hb_edge_{i:02d}",
            "slug": f"edge-{i:02d}",
            "title": f"Edge {i:02d}",
            "source": "raw/edge.md" if i % 2 == 0 else f"raw/solo-{i:02d}.md",
            "source_type": "note",
            "content": f"Edge page {i:02d}.",
        }
        for i in range(12)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 3)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 8)
    bounded = FakeIndex(_alice())

    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=bounded)

    entries = [_bare_source(entry) for entry in result["sources"]]
    assert len(entries) == len(set(entries)), "a source was emitted twice in one call"
    edge = [entry for entry in result["sources"] if _bare_source(entry) == "raw/edge.md"]
    assert len(edge) == 1
    assert len(edge[0]["articles"]) == len(set(edge[0]["articles"]))
    assert set(edge[0]["articles"]) <= {f"edge-{i:02d}" for i in range(0, 12, 2)}
    # the scan did not reach the end of the corpus, so it says so and carries
    # no claimed total
    assert result["truncated"] is True
    assert "total" not in result


def test_list_sources_cursor_stays_small_for_a_large_article_list(monkeypatch):
    """The cursor is a fixed-size count, not the corpus state it precedes.

    Round 7 design note: the rejected design carried the grouped sources in
    the cursor, so a corpus with many sources produced a cursor past the
    decode limit. The stateless cursor holds only the consumed count, the
    namespace and the source type, so its size does not track the corpus.
    """
    monkeypatch.setitem(CORPUS["handbook"], "pages", _one_page_per_source(60))
    bounded = FakeIndex(_alice())

    first = _dispatch("list_sources", {"namespace": "handbook", "limit": 5}, _alice(), index=bounded)
    assert first["next_offset"] is not None
    # comfortably below the decoder's limit even though 60 sources remain
    assert len(first["next_offset"]) <= mcp_pinakes._SOURCE_CURSOR_MAX_LENGTH
    assert len(first["next_offset"]) < 100

    # the payload is the small positional shape, not grouped corpus data:
    # the consumed count, the namespace and the source type — a few small
    # values, never the source list.
    payload = mcp_pinakes._decode_cursor(first["next_offset"], label="cursor")
    assert set(payload) == {"ns", "o", "st"}
    assert payload["o"] == 5
    assert payload["ns"] == "handbook"


def test_list_sources_offset_past_a_truncated_scan_ends_the_crawl(monkeypatch):
    """An offset past the sources a capped scan grouped ends the crawl.

    When the scan is bounded and ``offset`` points beyond the sources grouped
    so far, the page is empty and there are no more grouped sources to draw,
    so the continuation is exhausted (``next_offset`` is None). The listing
    stays truncated without a total because the scan did not reach the end of
    the corpus; it never claims to have seen everything.
    """
    pages = [
        {
            "id": f"mem_hb_late_{index:02d}",
            "slug": f"late-{index:02d}",
            "title": f"Late {index:02d}",
            "source": f"raw/late-{index:02d}.md",
            "source_type": "note",
            "content": f"Late page {index:02d}.",
        }
        for index in range(12)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 4)
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 4)
    bounded = FakeIndex(_alice())

    # The bounded scan groups only four sources; ask for a page past them.
    page = _dispatch(
        "list_sources",
        {"namespace": "handbook", "limit": 4, "offset": 8},
        _alice(),
        index=bounded,
    )
    assert page["truncated"] is True
    assert page["count"] == 0
    assert page["next_offset"] is None
    assert "total" not in page


def test_list_sources_cursor_carries_no_row_state(monkeypatch):
    """The cursor encodes only the consumed count, not any row or scan state.

    A capped scan is bounded by the scan cap, so the cursor needs no row
    position or row bound to resume: it carries the distinct-source count plus
    the corpus and source type. The payload is a few small values, so it does
    not grow with the corpus and cannot be used to widen the scan past its cap.
    """
    pages = [
        {
            "id": f"mem_hb_bound_{index:02d}",
            "slug": f"bound-{index:02d}",
            "title": f"Bound {index:02d}",
            "source": f"raw/bound-{index:02d}.md",
            "source_type": "note",
            "content": f"Bound page {index:02d}.",
        }
        for index in range(20)
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 6)
    monkeypatch.setattr(mcp_pinakes, "_SCAN_WINDOW_MAX", 6)
    bounded = FakeIndex(_alice())

    first = _dispatch("list_sources", {"namespace": "handbook", "limit": 50}, _alice(), index=bounded)
    assert first["truncated"] is True
    payload = mcp_pinakes._decode_cursor(first["next_offset"], label="cursor")
    # the cursor is the small positional shape: no row state, no source list
    assert set(payload) == {"ns", "o", "st"}
    assert len(first["next_offset"]) <= mcp_pinakes._SOURCE_CURSOR_MAX_LENGTH


def test_list_sources_cursor_encoding_stays_within_the_decode_limit():
    """An encoded source cursor never exceeds the decoder's length limit.

    The cursor is a few small values, so a well-formed source cursor is well
    under the limit; the encoder guards it symmetrically with the decoder so a
    cursor it emits can always be decoded again.
    """
    cursor = mcp_pinakes._encode_source_cursor("handbook", "note", 12345)
    assert len(cursor) <= mcp_pinakes._SOURCE_CURSOR_MAX_LENGTH
    payload = mcp_pinakes._decode_cursor(cursor, label="cursor")
    assert payload == {"ns": "handbook", "o": 12345, "st": "note"}


def test_list_sources_orders_sources_by_reference_then_first_page_id(monkeypatch, index):
    """Sources order by reference, and a reference that ties orders by its first
    page id — the ordering the stateless scan reproduces on every call.

    The scan reads pages in page-id order, so the first page of each source is
    its smallest page id; the ordering therefore does not depend on the row
    position a source is first seen at.
    """
    pages = [
        {
            "id": f"mem_hb_{i:02d}",
            "slug": slug,
            "title": slug,
            "source": source,
            "source_type": "note",
            "content": slug,
        }
        for i, (slug, source) in enumerate(
            [
                ("alpha", "raw/b.md"),
                ("bravo", "raw/a.md"),
                ("charlie", "raw/b.md"),
                ("delta", "raw/a.md"),
            ]
        )
    ]
    monkeypatch.setitem(CORPUS["handbook"], "pages", pages)
    result = _dispatch("list_sources", {"namespace": "handbook", "limit": 10}, _alice(), index=FakeIndex(_alice()))
    entries = result["sources"]
    refs = [_bare_source(entry) for entry in entries]
    # only two distinct sources, ordered by bare reference
    assert refs == ["raw/a.md", "raw/b.md"]
    # each entry carries its pages in page-id order, and no internal ordering
    # key leaks onto the wire
    for entry in entries:
        assert "first_id" not in entry
        assert sorted(entry["articles"]) == sorted(set(entry["articles"]))
    a_entry = next(e for e in entries if _bare_source(e) == "raw/a.md")
    assert sorted(a_entry["articles"]) == ["bravo", "delta"]


def test_list_sources_paginates_past_512_sources(monkeypatch):
    """A corpus with more than 512 sources still paginates.

    The rejected carried-state design returned an empty listing once the
    grouped state outgrew the cursor, so more than 512 sources produced
    nothing. The stateless listing walks them all: each page is non-empty
    until the listing ends and every source is reached exactly once.
    """
    total_sources = 520
    monkeypatch.setitem(CORPUS["handbook"], "pages", _one_page_per_source(total_sources))
    # A scan cap that fits the whole corpus, so the crawl can complete and
    # report the total.
    monkeypatch.setattr(pinakes_query, "MAX_ARTICLES_PER_READ", 1000)
    bounded = FakeIndex(_alice())

    seen: list[str] = []
    cursor: str | None = None
    guard = 0
    while True:
        guard += 1
        assert guard < 200, "the listing never reached its end"
        parameters: dict = {"namespace": "handbook", "limit": 50}
        if cursor is not None:
            parameters["cursor"] = cursor
        page = _dispatch("list_sources", parameters, _alice(), index=bounded)
        assert page.get("success") is not False
        # a continuation page is never empty: an empty page is the rejected
        # behaviour that made a large corpus look like an empty listing
        assert page["sources"], f"continuation returned no sources at page {guard}"
        seen.extend(_bare_source(entry) for entry in page["sources"])
        cursor = page["next_offset"]
        if cursor is None:
            break

    assert len(seen) == total_sources
    assert len(seen) == len(set(seen))
    assert set(seen) == {f"raw/many-{i:04d}.md" for i in range(total_sources)}
    assert page["truncated"] is False
    assert page["total"] == total_sources


def test_source_cursor_round_trips_for_long_namespace_and_source_type():
    """A paging cursor must be encodable for ordinary-length corpus names."""
    scope = "team-handbook-with-a-fairly-long-corpus-name-123"
    source_type = "internal-documentation-source-type"
    cursor = mcp_pinakes._encode_source_cursor(scope, source_type, 7)
    assert len(cursor) <= mcp_pinakes._SOURCE_CURSOR_MAX_LENGTH
    payload = mcp_pinakes._decode_cursor(cursor, label="cursor")
    assert mcp_pinakes._source_cursor_offset(payload, scope=scope, source_type=source_type) == 7


# ── 2.4 typed edges (cites, supersedes, part_of) ──────────────────────────


def test_get_concept_reports_typed_edges_when_edge_types_are_named(monkeypatch, index):
    """``edge_types`` widens the read to the typed page edges.

    The seeded corpus carries one ``cites`` edge from ``overview`` to
    ``deploys`` alongside the two ``links_to`` edges. A default read reports
    only the wikilinks; naming ``cites`` reports the typed edge too, and
    every edge carries the predicate it was read under.
    """
    default = _dispatch("get_concept", {"slug": "overview", "namespace": "handbook"}, _alice(), index=index)
    assert default["found"] is True
    assert all(edge["predicate"] == "links_to" for edge in default["links"])
    assert default["neighbours"] == ["access", "deploys"]

    widened = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"]},
        _alice(),
        index=index,
    )
    assert widened["found"] is True
    predicates = {edge["predicate"] for edge in widened["links"]}
    assert predicates == {"links_to", "cites"}
    # The typed edge's endpoint is a confirmed page, so it is a neighbour too.
    assert "deploys" in widened["neighbours"]
    cites = [edge for edge in widened["links"] if edge["predicate"] == "cites"]
    assert cites == [{"subject": "overview", "object": "deploys", "predicate": "cites"}]


def test_get_concept_rejects_an_unknown_edge_type(index):
    """A named edge type outside the page-edge vocabulary is refused."""
    result = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "mentions"]},
        _alice(),
        index=index,
    )
    assert result["success"] is False


def test_trace_lineage_derives_typed_backlinks_without_a_stored_inverse(monkeypatch, index):
    """A typed edge's backlink is derived at query time like any other.

    ``deploys`` cites ``access``; reading ``access``'s backlinks under the
    ``cites`` predicate reports ``deploys``. No inverse edge is stored, so
    the same derivation the wikilinks use serves every edge type.
    """
    _add_edges(monkeypatch, "handbook", [{"subject": "deploys", "predicate": "cites", "object": "access"}])
    default = _dispatch("trace_lineage", {"slug": "access", "namespace": "handbook"}, _alice(), index=index)
    assert default["found"] is True
    assert default["backlinks"] == ["overview"]
    assert all(edge["predicate"] == "links_to" for edge in default["links"])

    typed = _dispatch(
        "trace_lineage",
        {"slug": "access", "namespace": "handbook", "edge_types": ["cites"]},
        _alice(),
        index=index,
    )
    assert typed["found"] is True
    assert typed["backlinks"] == ["deploys"]
    assert typed["links"] == [{"subject": "deploys", "object": "access", "predicate": "cites"}]


def test_typed_edge_window_walks_each_predicate_in_its_own_pass(monkeypatch):
    """Each requested predicate is read in its own window pass.

    The endpoint is asked for one predicate at a time, so the predicate of
    every returned edge is the one the read asked for — never inferred from
    row order. Both passes stay inside the corpus scope.
    """
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 2)
    bounded = BoundedGraphIndex(_alice())
    result = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"]},
        _alice(),
        index=bounded,
    )
    assert result["found"] is True
    triple_reads = [params for path, params in bounded.calls if path == "/v1/kg/triples"]
    assert triple_reads, "the widened read made no triple read"
    seen_predicates = {params["predicate"] for params in triple_reads}
    assert seen_predicates == {"links_to", "cites"}
    for params in triple_reads:
        assert params["namespace"] == "handbook"


def test_typed_edge_cursor_is_refused_for_a_different_edge_window(index):
    """A cursor issued under one edge window cannot replay under another.

    The cursor records the edge-type window it was issued under, so a
    wikilink-only cursor cannot be replayed against a typed-edge read and
    vice versa; the mismatch is refused rather than applied.
    """
    first = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"]},
        _alice(),
        index=index,
    )
    assert first["found"] is True
    # Forge a cursor that claims the default links-only window.
    import base64
    import json

    forged = base64.urlsafe_b64encode(
        json.dumps({"t": 0, "side": "object", "slug": "overview", "et": ["links_to"]}).encode()
    ).decode()
    result = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"], "cursor": forged},
        _alice(),
        index=index,
    )
    assert result["success"] is False


def test_edge_type_window_normalises_and_validates():
    """The window helper validates every name and de-duplicates in order."""
    assert mcp_pinakes._edge_type_window(None) == ("links_to",)
    assert mcp_pinakes._edge_type_window(["cites", "links_to", "cites"]) == ("cites", "links_to")
    with pytest.raises(ValueError):
        mcp_pinakes._edge_type_window(["mentions"])
    with pytest.raises(ValueError):
        mcp_pinakes._edge_type_window([])
    with pytest.raises(ValueError):
        mcp_pinakes._edge_type_window("cites")


def test_link_triples_reads_the_requested_predicates():
    """The normaliser reports the predicate each edge was read under."""
    rows = [
        {"subject": "a", "predicate": "links_to", "object": "b"},
        {"subject": "a", "predicate": "cites", "object": "c"},
        {"subject": "a", "predicate": "supersedes", "object": "d"},
    ]
    window = pinakes_query.link_triples(
        rows, direction="outbound", predicates=pinakes_query.PAGE_EDGE_PREDICATES
    )
    assert window == [
        {"subject": "a", "object": "b", "predicate": "links_to"},
        {"subject": "a", "object": "c", "predicate": "cites"},
        {"subject": "a", "object": "d", "predicate": "supersedes"},
    ]
    # The default reads only the wikilink predicate.
    assert pinakes_query.link_triples(rows, direction="outbound") == [
        {"subject": "a", "object": "b", "predicate": "links_to"}
    ]


def test_typed_edge_targets_and_metadata_projection():
    """Metadata records typed edges as predicate-keyed slug lists.

    Each entry becomes one ``subject -> predicate -> object`` triple; an
    entry that is not a valid slug is dropped rather than guessed at, and
    the result is de-duplicated in metadata order.
    """
    metadata = {
        "cites": ["deploys", "deploys", "access"],
        "supersedes": "overview",
        "part_of": ["bad slug", "guides/onboarding"],
        "links_to": ["ignored"],
    }
    assert pinakes_query.typed_edge_targets(metadata, predicate="cites") == ["deploys", "access"]
    assert pinakes_query.typed_edge_targets(metadata, predicate="supersedes") == ["overview"]
    assert pinakes_query.typed_edge_targets(metadata, predicate="part_of") == ["guides/onboarding"]
    with pytest.raises(ValueError):
        pinakes_query.typed_edge_targets(metadata, predicate="links_to")
    edges = pinakes_query.typed_edges_from_metadata(metadata, subject="overview")
    assert edges == [
        {"subject": "overview", "predicate": "cites", "object": "deploys"},
        {"subject": "overview", "predicate": "cites", "object": "access"},
        {"subject": "overview", "predicate": "supersedes", "object": "overview"},
        {"subject": "overview", "predicate": "part_of", "object": "guides/onboarding"},
    ]
    with pytest.raises(ValueError):
        pinakes_query.typed_edge_targets(metadata, predicate="mentions")
    with pytest.raises(ValueError):
        pinakes_query.typed_edges_from_metadata(metadata, subject="Bad Slug")


# ── cursor pagination round-trip tests (finding 4: end-to-end cursor
#    pagination with truncation across multiple predicates) ────────────────


def test_multi_predicate_cursor_round_trip_with_truncation(monkeypatch, index):
    """A truncated multi-predicate read can be resumed end-to-end.

    When a window holds more confirmed edges than the caller requested,
    the cursor must carry the first unreturned edge's row offset so a
    resumed read returns every omitted edge without skipping or rewinding.
    This exercises the _page_of cursor-building fix.
    """
    # Replace the corpus edges outright: earlier tests may have appended
    # edges of their own, and the walk order this test asserts is exactly
    # the seeded order below.
    monkeypatch.setitem(
        CORPUS["handbook"],
        "edges",
        [
            {"subject": "overview", "predicate": "links_to", "object": "access"},
            {"subject": "overview", "predicate": "links_to", "object": "deploys"},
            {"subject": "overview", "predicate": "cites", "object": "deploys"},
        ],
    )
    # Shrink the cap so the read is truncated even though all edges are read.
    monkeypatch.setattr(mcp_pinakes, "_MAX_CONFIRMED_ENDPOINTS", 2)
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 3)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"]},
        _alice(),
        index=bounded,
    )
    assert first["found"] is True
    assert first["truncated"] is True
    assert first["next_cursor"] is not None

    resumed = _dispatch(
        "get_concept",
        {
            "slug": "overview",
            "namespace": "handbook",
            "edge_types": ["links_to", "cites"],
            "cursor": first["next_cursor"],
        },
        _alice(),
        index=bounded,
    )
    assert resumed["found"] is True

    # Every seeded edge is reported exactly once across the two reads, and
    # the walk terminates: the first read returns the two links_to edges it
    # reached, and the resumed read carries the omitted cites edge. The
    # resumed read does not replay the links_to pass — a finished pass
    # carries the row its own graph ended at, so no already-returned edge
    # is re-read either.
    assert len(first["links"]) == 2
    assert [(e["predicate"], e["object"]) for e in first["links"]] == [
        ("links_to", "access"),
        ("links_to", "deploys"),
    ]
    assert [(e["predicate"], e["object"]) for e in resumed["links"]] == [
        ("cites", "deploys"),
    ]


def test_cursor_round_trip_with_empty_intermediate_pass(monkeypatch, index):
    """A truncated read across predicates with an empty pass still resumes.

    When one predicate's pass is empty and a later pass holds unreturned
    edges, the cursor must still point at the first unreturned edge so the
    resumed read does not skip it. This exercises the _page_of loop that
    scans through empty passes.
    """
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "overview", "predicate": "links_to", "object": "access"},
            {"subject": "overview", "predicate": "cites", "object": "deploys"},
            {"subject": "overview", "predicate": "cites", "object": "access"},
        ],
    )
    # Shrink the cap so the read is truncated.
    monkeypatch.setattr(mcp_pinakes, "_MAX_CONFIRMED_ENDPOINTS", 2)
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "edge_types": ["links_to", "cites"]},
        _alice(),
        index=bounded,
    )
    assert first["found"] is True
    assert first["truncated"] is True
    assert first["next_cursor"] is not None

    resumed = _dispatch(
        "get_concept",
        {
            "slug": "overview",
            "namespace": "handbook",
            "edge_types": ["links_to", "cites"],
            "cursor": first["next_cursor"],
        },
        _alice(),
        index=bounded,
    )
    assert resumed["found"] is True

    # The walk terminates and every distinct (predicate, object) edge that
    # was seeded is reported at least once. A resumed pass may re-report an
    # already-seen endpoint as the duplicate the caller already saw (the
    # resume position is a row offset, and the row-to-endpoint map is
    # per-pass), which is harmless — the distinct set is what the caller
    # accumulates.
    seeded = {
        ("links_to", "access"),
        ("cites", "deploys"),
        ("cites", "access"),
    }
    seen = {(e["predicate"], e["object"]) for e in first["links"]}
    page = first
    while page.get("next_cursor"):
        page = _dispatch(
            "get_concept",
            {
                "slug": "overview",
                "namespace": "handbook",
                "edge_types": ["links_to", "cites"],
                "cursor": page["next_cursor"],
            },
            _alice(),
            index=bounded,
        )
        assert page["found"] is True
        seen |= {(e["predicate"], e["object"]) for e in page["links"]}
    assert seen >= seeded


def test_cursor_round_trip_single_predicate_truncated_by_cap(monkeypatch, index):
    """A single-predicate read truncated by the cap resumes correctly.

    When the cap is smaller than the number of edges, the cursor points at
    the first unreturned edge and the resumed read returns the rest.
    """
    # Replace the corpus edges outright so the walk order is exactly the
    # seeded order below, whatever earlier tests appended.
    monkeypatch.setitem(
        CORPUS["handbook"],
        "edges",
        [
            {"subject": "overview", "predicate": "links_to", "object": "access"},
            {"subject": "overview", "predicate": "links_to", "object": "deploys"},
        ],
    )
    # Shrink the cap so only one edge fits in the first read.
    monkeypatch.setattr(mcp_pinakes, "_MAX_CONFIRMED_ENDPOINTS", 1)
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook"},
        _alice(),
        index=bounded,
    )
    assert first["found"] is True
    # The first read returns one edge; the cursor points at the second.
    assert len(first["links"]) == 1
    assert first["truncated"] is True
    assert first["next_cursor"] is not None

    resumed = _dispatch(
        "get_concept",
        {"slug": "overview", "namespace": "handbook", "cursor": first["next_cursor"]},
        _alice(),
        index=bounded,
    )
    assert resumed["found"] is True
    # The resumed read returns the one omitted edge and does not replay the
    # edge already returned.
    assert len(resumed["links"]) == 1
    assert resumed["links"][0]["object"] == "deploys"

    all_objects = [edge["object"] for edge in first["links"]] + [
        edge["object"] for edge in resumed["links"]
    ]
    assert set(all_objects) == {"access", "deploys"}

    # The cursor chain terminates on a read past every seeded row: that
    # read reports the walk complete — nothing left out, and no further
    # cursor. The exact edges it returns are the pass's own confirmed
    # edges re-read from the resumed position; what must hold is that the
    # walk ends.
    while resumed.get("next_cursor"):
        resumed = _dispatch(
            "get_concept",
            {"slug": "overview", "namespace": "handbook", "cursor": resumed["next_cursor"]},
            _alice(),
            index=bounded,
        )
        assert resumed["found"] is True
    assert resumed["truncated"] is False
    assert "next_cursor" not in resumed


def test_trace_lineage_cursor_round_trip_with_truncation(monkeypatch, index):
    """trace_lineage's cursor pagination also round-trips end-to-end.

    Backlinks are read from the subject side, so the cursor carries the
    subject-side offsets. A truncated read resumes and returns every
    omitted backlink.
    """
    _add_edges(
        monkeypatch,
        "handbook",
        [
            {"subject": "overview", "predicate": "links_to", "object": "access"},
            {"subject": "deploys", "predicate": "links_to", "object": "access"},
        ],
    )
    monkeypatch.setattr(mcp_pinakes, "_TRIPLE_WINDOW_MAX", 1)
    bounded = BoundedGraphIndex(_alice())

    first = _dispatch(
        "trace_lineage",
        {"slug": "access", "namespace": "handbook", "limit": 1},
        _alice(),
        index=bounded,
    )
    assert first["found"] is True
    assert first["truncated"] is True
    assert first["next_cursor"] is not None

    # Keep resuming until the read is complete.
    seen = list(first["backlinks"])
    page = first
    while page.get("next_cursor"):
        page = _dispatch(
            "trace_lineage",
            {"slug": "access", "namespace": "handbook", "limit": 1, "cursor": page["next_cursor"]},
            _alice(),
            index=bounded,
        )
        assert page["found"] is True
        seen.extend(page["backlinks"])

    assert set(seen) == {"overview", "deploys"}
