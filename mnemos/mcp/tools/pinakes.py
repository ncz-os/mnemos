"""MCP wiki-semantic tool handlers for PINAKES (roadmap P2).

A corpus reaches an agent through the MNEMOS MCP as a namespace of page
memories plus ``links_to`` triples between them. The verbs here are thin
readers over that derived index — no new store, no second search stack:

* ``list_articles``  — every page in one corpus, paged.
* ``search_articles`` — vector + FTS search, bounded to one corpus.
* ``get_concept``    — one page with its outbound neighbours (``links_to`` by
  default; ``edge_types`` may widen the read to the typed page edges).
* ``trace_lineage``  — the pages that link *to* one page (derived backlinks,
  derived the same way for every edge type).
* ``list_sources``   — the raw sources a corpus was compiled from.
* ``answer_question`` — a cited answer assembled only from pages this read
  actually returned.
* ``get_source_trust`` — the source tier and provenance recorded for one page,
  and whether the publish gate would accept it (P5).

The trust verbs resolve their corpus the same way the read verbs do. They
return a *decision about a source* — a tier label, the reviewer that recorded
it, and the stable reason code for a refusal — never page text, and never an
instruction read out of a page.

Every verb resolves exactly one corpus scope with the same fence the P1
reachability slice uses (:func:`mnemos.mcp.tools.memory._explicit_namespace`),
so a verb can never widen past the caller's principal: a non-root caller may
name only its own namespace, root may name any, and a transport with no
principal may name none. A verb that cannot resolve a scope is completed with
``found: false`` instead of falling through to an unscoped read.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from mnemos.core.auth_context import UserContext
from mnemos.core.injection_defense import defend as _defend_untrusted
from mnemos.core.injection_defense import is_framed as _is_framed
from mnemos.domain.pinakes import normalize_slug
from mnemos.domain.pinakes import query as pinakes_query
from mnemos.domain.pinakes.trust import (
    ATTRIBUTION_REVIEWER,
    ATTRIBUTION_KEY,
    SOURCE_TIERS,
    SOURCE_TIER_KEY,
    PublishRequest,
    TRUST_SOURCE_MISSING,
    TierAttribution,
    evaluate_publish,
    normalize_tier,
    plan_attribution,
    resolve_source_tier,
)

from ._runtime import (
    MCP_DEFAULT_LIMIT_MAX,
    MCP_OFFSET_MAX,
    _bounded_int,
    _rest_get,
    _rest_post,
    _tool,
)
from .memory import _connector_namespace, _explicit_namespace

#: Upper bound on one search page; the REST profile caps clamp further.
_SEARCH_LIMIT_MAX = 100

#: Upper bound on one page-row window read while scanning for distinct sources.
_SCAN_WINDOW_MAX = 500

#: Upper bound on one triple-row window read while walking ``links_to`` edges.
_TRIPLE_WINDOW_MAX = 500

#: Upper bound on the ``links_to`` triple rows one verb may page through.
#: A graph read that hits this bound is reported as truncated rather than
#: presented as the whole neighbourhood.
_MAX_TRIPLES_PER_READ = 10_000

#: Upper bound on the confirmed endpoints a neighbour or backlink read may
#: collect before it reports the result as truncated.
_MAX_CONFIRMED_ENDPOINTS = 1_000

#: Upper bound on the citation list an answer may carry.
_ANSWER_LIMIT_MAX = pinakes_query.MAX_ANSWER_SOURCES

#: Upper bound on a question's length.
_MAX_QUESTION_LENGTH = 1000

#: Maximum length of an opaque continuation cursor string.
_CURSOR_MAX_LENGTH = 4096

#: Upper bound on the ``list_sources`` continuation cursor. The cursor carries
#: no corpus data and no source list — only the namespace, the normalized
#: source type and the distinct-source count — so it stays a small fixed size
#: regardless of how many sources or pages the corpus holds. 1024 characters
#: leaves room for namespaces and source types of any permitted length.
_SOURCE_CURSOR_MAX_LENGTH = 1024

#: Upper bound on the token budget the tiered read accepts (mirrors the
#: REST route's ``MAX_TOKEN_BUDGET``).
_TIERED_READ_BUDGET_MAX = 200_000

#: Upper bound on the record window the tiered read accepts (mirrors the
#: REST route's ``MAX_RECORDS_PER_READ``).
_TIERED_READ_LIMIT_MAX = 200

# Keep inline packs within a practical MCP response size.
_AGENT_PACK_INLINE_MAX_BYTES = 1_000_000


def _encode_cursor(payload: dict[str, Any]) -> str:
    """Encode a small continuation payload as an opaque base64 cursor string."""
    data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.b64encode(data).decode("ascii")


def _decode_cursor(value: object, *, label: str) -> dict[str, Any]:
    """Decode and validate one opaque cursor string.

    A cursor is base64 of a small JSON object; anything else — not a string,
    not decodable, not the expected shape — is refused with a clear error
    rather than read as a position.
    """
    if value is None:
        return {}
    if not isinstance(value, str) or not value:
        raise ValueError(f"{label} must be a non-empty cursor string")
    if len(value) > _CURSOR_MAX_LENGTH:
        raise ValueError(f"{label} must be at most {_CURSOR_MAX_LENGTH} characters")
    try:
        raw = base64.b64decode(value.encode("ascii"))
        payload = json.loads(raw.decode("utf-8"))
    except Exception:
        raise ValueError(f"{label} is not a valid continuation cursor") from None
    if not isinstance(payload, dict):
        raise ValueError(f"{label} is not a valid continuation cursor")
    return payload


def _page_params(scope: str, *, limit: int, offset: int = 0, extra: dict[str, str] | None = None) -> dict[str, Any]:
    metadata = pinakes_query.article_metadata_filter()
    if extra:
        metadata.update(extra)
    return {
        "namespace": scope,
        "meta": [f"{key}:{value}" for key, value in metadata.items()],
        "limit": limit,
        "offset": offset,
    }


def _principal_namespace(user: UserContext | None) -> str | None:
    """Return the corpus a principal is pinned to, when it names one."""
    if user is None:
        return None
    namespace = user.namespace
    if isinstance(namespace, str) and namespace.strip():
        return namespace
    return None


def _corpus_scope(namespace: str | None, user: UserContext | None) -> str | None:
    """Resolve the one corpus a wiki verb reads.

    Unlike an ordinary memory list, a wiki verb is *definitionally* about a
    single corpus, so "read everything" is never a valid answer. Resolution
    order, each step bounded before it is used:

    1. an explicit ``namespace`` — fenced by :func:`_explicit_namespace`, so
       a name outside the caller's scope raises before any read (naming one
       on a principal-less transport is refused outright);
    2. for a root principal, the connector default stamp
       (:func:`_connector_namespace`) — root may read any namespace, so the
       write stamp is a valid read scope for it;
    3. otherwise the principal's own namespace, when the transport carries
       one. The REST layer pins every non-root principal to that namespace,
       so it is the only corpus such a caller can read; the connector default
       never stands in for it, and naming the namespace explicitly is
       equivalent to omitting the argument.

    When none of those name a corpus the verb has nothing to read and the
    caller is told so (``None``) rather than issuing an unscoped read.
    """
    if namespace is not None:
        # Fenced; raises on a name outside the caller's scope.
        return _explicit_namespace(namespace, user) or None
    if user is not None and user.role == "root":
        # Root reads any corpus, so the connector default is the one caller
        # for which the write stamp is also a valid read scope.
        return _connector_namespace()
    return _principal_namespace(user)


def _frame_article(article: dict[str, Any]) -> dict[str, Any]:
    """Frame the free-form text of one article projection, in place.

    Three fields carry text a publisher wrote rather than an identifier the
    caller addresses the page by:

    * ``summary`` — clipped body text;
    * ``title`` — the stored display title;
    * ``source`` — the raw source reference the ingest pipeline stamped.

    All three are framed as untrusted reference data, the same boundary the
    body carries. The identifiers a caller uses to address the page again —
    ``slug``, ``namespace``, ``memory_id`` and ``source_type`` — stay
    machine-readable as stored, because a slug is an argument to
    ``get_concept`` and ``trace_lineage`` and a framed value would not
    round-trip.
    """
    for key in ("summary", "title", "source"):
        value = article.get(key)
        if isinstance(value, str) and value and not _is_framed(value):
            article[key] = _untrusted(value)
    return article


def _rows(response: Any) -> list[dict[str, Any]]:
    rows = response.get("memories") if isinstance(response, dict) else None
    if not isinstance(rows, list):
        return []
    return [row for row in rows if isinstance(row, dict)]


def _search_results(response: Any) -> list[dict[str, Any]]:
    rows = response.get("results") if isinstance(response, dict) else None
    if not isinstance(rows, list):
        return _rows(response)
    return [row for row in rows if isinstance(row, dict)]


def _untrusted(text: str) -> str:
    """Frame text derived from a stored page as reference data."""
    return _defend_untrusted(text)


def _article(row: dict[str, Any]) -> dict[str, Any]:
    """Project one page row for the wire, framing its text as reference data."""
    article = pinakes_query.article_summary(row)
    metadata = row.get("metadata")
    if not article.get("source") and isinstance(metadata, dict) and isinstance(metadata.get("source"), str):
        # Provenance is free-form publisher text, so it is framed like the
        # body rather than returned as an addressable identifier.
        article["source"] = metadata["source"]
    # One framing pass over summary, title and source once the projection is
    # complete, so no field is inserted after framing and needs a second one.
    _frame_article(article)
    content = row.get("content")
    if isinstance(content, str):
        article["content"] = _defend_untrusted(content)
    return article


#: Accepted ``mode`` values and the REST body each maps onto. The REST search
#: contract has one vector switch (``semantic``): ``True`` embeds the query and
#: falls back to FTS when the embedder is unavailable, ``False`` runs FTS only.
#: There is no separate hybrid request, so an unsupported mode is refused
#: rather than silently building the same body as another mode.
_SEARCH_MODES: dict[str, dict[str, Any]] = {
    "semantic": {"semantic": True},
    "lexical": {"semantic": False},
}


def _mode_body(mode: object, *, label: str) -> dict[str, Any]:
    """Return the REST search body fragment for one supported mode."""
    if mode is not None and not isinstance(mode, str):
        raise ValueError(f"{label} must be a string")
    normalized = (mode or "").strip().lower() or next(iter(_SEARCH_MODES))
    if normalized not in _SEARCH_MODES:
        supported = ", ".join(sorted(_SEARCH_MODES))
        raise ValueError(f"{label} must be one of: {supported}")
    return dict(_SEARCH_MODES[normalized])


def _page_search_rows(response: Any) -> list[dict[str, Any]]:
    """Return only the page memories in a search response.

    The predicate travels with the search request, which is what keeps
    non-page memories out of the window in the first place. It is applied
    again here because a backend that answers a partial request must not let
    a non-page row through: a row without page metadata is never a page.
    """
    pages: list[dict[str, Any]] = []
    for row in _search_results(response):
        metadata = row.get("metadata")
        if not isinstance(metadata, dict):
            continue
        if metadata.get(pinakes_query.PAGE_TYPE_KEY) != pinakes_query.PAGE_TYPE_LETTER:
            continue
        pages.append(row)
    return pages


def _empty(scope: str | None, **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"found": False, "namespace": scope}
    out.update(extra)
    return out


def _validate_question(text: object) -> str:
    if not isinstance(text, str):
        raise ValueError("question must be a string")
    question = text.strip()
    if not question:
        raise ValueError("question must be non-empty")
    if len(question) > _MAX_QUESTION_LENGTH:
        raise ValueError(f"question must be at most {_MAX_QUESTION_LENGTH} characters")
    return question


#: Words that carry no grounding evidence on their own. This is the same
#: policy the citation scorer uses (:data:`pinakes_query.STOP_WORDS`), so a
#: question and the citations scored against it drop exactly the same words.
_STOP_WORDS = pinakes_query.STOP_WORDS


def _question_terms(question: str) -> list[str]:
    """Return the search terms of a question, content words first.

    A question is prose (``what does onboarding say about access?``); the
    search verbs take keywords. Stop words are dropped — with the shared
    policy — so a word like "does" or "is" cannot by itself return the whole
    corpus. Terms are ranked by length so the most specific words lead, and
    the longest six are kept when there are more.
    """
    words = [w for w in re.split(r"[^0-9a-z]+", question.lower()) if len(w) >= 2]
    terms = [w for w in words if w not in _STOP_WORDS]
    if not terms:
        # Every word is a stop word: there is nothing to search with, and the
        # caller's own text is not a term either — it would only match other
        # stop words. An empty list makes the citation step ground nothing.
        return []
    if len(terms) > 6:
        terms = sorted(terms, key=lambda w: (-len(w), terms.index(w)))[:6]
    return terms


# ── 3.3 list / search ──────────────────────────────────────────────────────


async def tool_list_articles(
    namespace: str | None = None,
    limit: int = 20,
    offset: int = 0,
    source_type: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """List the pages of one corpus.

    ``namespace`` names the corpus and is fenced to the caller's scope
    before any read. Naming nothing falls back to the connector default (a
    write-stamp convenience) or the principal's own namespace; when neither
    applies the verb reports an empty corpus rather than reading every
    namespace. ``source_type`` narrows to the pages compiled from one kind
    of source.
    """
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=MCP_DEFAULT_LIMIT_MAX)
    offset = _bounded_int(offset, label="offset", minimum=0, maximum=MCP_OFFSET_MAX)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, articles=[], total=0)
    extra = None
    if source_type is not None:
        extra = {pinakes_query.SOURCE_TYPE_KEY: pinakes_query.bound_source_type(source_type)}
    params = _page_params(scope, limit=limit, offset=offset, extra=extra)
    response = await _rest_get("/v1/memories", params=params)
    rows = _rows(response)
    total = response.get("total") if isinstance(response, dict) else None
    return {
        "found": True,
        "namespace": scope,
        "articles": [_frame_article(pinakes_query.article_summary(row)) for row in rows],
        "count": len(rows),
        "total": total if isinstance(total, int) else len(rows),
        "limit": limit,
        "offset": offset,
        "next_offset": offset + len(rows) if len(rows) == limit else None,
    }


async def tool_search_articles(
    query: str,
    namespace: str | None = None,
    limit: int = 10,
    mode: str = "semantic",
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Search the pages of one corpus (vector + FTS), never across corpora.

    The namespace is fenced exactly as on ``search_memories`` and is always
    sent on the request, so a search that resolves no scope returns an empty
    corpus result instead of an unscoped read.

    ``mode`` maps onto the REST search contract: ``semantic`` embeds the
    query (falling back to full text when the embedder is unavailable) and
    ``lexical`` runs full text only. No other mode is accepted, because the
    contract has no third request shape to send.

    The page predicate is applied server-side with the page metadata filter,
    so non-page memories cannot occupy the result window and hide pages the
    caller asked for.
    """
    if not isinstance(query, str) or not query.strip():
        raise ValueError("query must be non-empty")
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=_SEARCH_LIMIT_MAX)
    mode_body = _mode_body(mode, label="mode")
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, articles=[], count=0)
    body: dict[str, Any] = {
        "query": query,
        "limit": limit,
        "namespace": scope,
        "meta": [f"{key}:{value}" for key, value in pinakes_query.article_metadata_filter().items()],
        **mode_body,
    }
    response = await _rest_post("/v1/memories/search", body)
    rows = _page_search_rows(response)[:limit]
    articles = [_frame_article(pinakes_query.article_summary(row)) for row in rows]
    return {
        "found": True,
        "namespace": scope,
        "query": query,
        "articles": articles,
        "count": len(articles),
    }


# ── 3.4 concept / lineage ──────────────────────────────────────────────────


def _cursor_starts(
    payload: dict[str, Any],
    *,
    side: str,
    slug: str,
    window: Sequence[str],
) -> dict[str, int]:
    """Return the per-predicate resume positions a graph cursor carries.

    The cursor records which side of the edge it applies to and the slug it
    was issued for, so a cursor for ``overview``'s outbound edges cannot be
    replayed against ``access``'s backlinks, and the edge-type window it was
    issued under, so a wikilink-only cursor cannot be replayed against a
    typed-edge read. Any mismatch is refused (``None``-free contract: the
    caller raises) rather than applied.

    The positions are the ``(predicate, offset)`` pairs the truncated read
    reported. A cursor carries a position for every predicate pass the walk
    reached, and none for a pass it never reached: that pass has no position
    of its own yet, and a resumed read walks it from the start rather than
    being advanced past rows it has never seen. A position under a predicate
    outside the requested window, or a duplicate, is refused rather than
    applied. A legacy single-offset cursor (``{"t": n}``, issued before
    typed edges existed) is accepted only for the default links-only window:
    it replays every predicate pass from ``n``, which is the same walk the
    pre-typed-edge verb performed.
    """
    if not payload:
        return {}
    if payload.get("side") != side or payload.get("slug") != slug:
        raise ValueError("cursor does not match this corpus, page or edge direction")
    stored_window = payload.get("et")
    # A cursor carries the window it was issued under. A payload that predates
    # the window key (``et`` absent) is a legacy cursor, which addressed the
    # default links-only window only and may never replay against a widened
    # read; a payload that names a window must name exactly this read's.
    if stored_window is None:
        if list(window) != [pinakes_query.LINK_PREDICATE]:
            raise ValueError("cursor does not match this read's edge types")
    elif not isinstance(stored_window, list) or list(stored_window) != list(window):
        raise ValueError("cursor does not match this read's edge types")
    positions = payload.get("p")
    if isinstance(positions, list) and positions:
        starts: dict[str, int] = {}
        for item in positions:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValueError("cursor does not match this read's resume positions")
            predicate, offset = item
            if not isinstance(predicate, str) or predicate not in window:
                raise ValueError("cursor does not match this read's edge types")
            if predicate in starts:
                raise ValueError("cursor carries one resume position per requested edge type")
            if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
                raise ValueError("cursor does not match this read's resume positions")
            starts[predicate] = offset
        if len(starts) > len(window):
            raise ValueError("cursor does not match this read's edge types")
        return starts
    legacy = payload.get("t")
    if legacy is not None:
        if isinstance(legacy, bool) or not isinstance(legacy, int) or legacy < 0:
            raise ValueError("cursor does not match this read's resume positions")
        return {predicate: legacy for predicate in window}
    raise ValueError("cursor does not carry resume positions")


def _edge_type_window(edge_types: Sequence[str] | None) -> tuple[str, ...]:
    """Validate and normalise the edge types one graph read may request.

    ``None`` (the default) reads only ``links_to`` — the wikilink predicate —
    so a typed edge never appears in an answer that asked for links. Naming
    types widens the read to exactly those page-edge predicates; each must be
    a known edge type, and the window is de-duplicated in first-seen order so
    one predicate is never walked twice.
    """
    if edge_types is None:
        return (pinakes_query.LINK_PREDICATE,)
    if not isinstance(edge_types, Sequence) or isinstance(edge_types, (str, bytes)):
        raise ValueError("edge_types must be a sequence of edge-type names")
    window: list[str] = []
    for value in edge_types:
        if not isinstance(value, str) or value not in pinakes_query.PAGE_EDGE_PREDICATES:
            raise ValueError(f"edge_types must name page-edge predicates from {pinakes_query.PAGE_EDGE_PREDICATES}")
        if value not in window:
            window.append(value)
    if not window:
        raise ValueError("edge_types must not be empty; omit the argument for links_to only")
    return tuple(window)


async def _linked_edges(
    *,
    scope: str,
    direction: str,
    want: int,
    starts: dict[str, int] | None = None,
    predicates: Sequence[str] = (pinakes_query.LINK_PREDICATE,),
    **filters: str,
) -> tuple[list[dict[str, Any]], bool, list[tuple[str, int]] | None]:
    """Read page edges of one corpus, confirmed against the corpus.

    A page edge is ``slug -> predicate -> slug`` where ``predicate`` names
    the relationship: ``links_to`` for a wikilink, or one of the typed edge
    predicates (``cites`` / ``supersedes`` / ``part_of``). Reading the edges
    is only the first half of the answer: each endpoint is checked against
    the corpus by :func:`_confirm_corpus_pages`, because an edge can outlive
    the page it names, so a well-formed slug is not by itself a page.

    ``predicates`` restricts the read to one or more edge types. Each is
    walked in its own window pass with its own cursor position, so the
    predicate of every returned edge is the one this pass asked for — it is
    never inferred from row order. The default reads only ``links_to`` — a
    wikilink — so a typed edge never appears in an answer that asked for
    links. With more than one predicate the walk resumes per predicate: a
    truncated read carries one resume position per predicate, and the
    caller's continuation replays each pass from its own position.

    Every pass keeps its own position, and a row offset never migrates
    between predicates: it always belongs to the predicate it was read under.
    A pass that ran to the end of its predicate graph is finished and carries
    the offset that graph ended at, so a resumed read does not re-read it; a
    pass the walk never reached carries the position its own cursor carried,
    so it is not skipped and not advanced past rows it has never seen.

    The KG endpoint pages rows, so the read walks bounded windows in graph
    order and confirms each window as it arrives. It stops when ``want``
    confirmed endpoints have accumulated or the graph is exhausted. A single
    capped page is therefore never mistaken for the whole neighbourhood: a
    dangling edge in the first window cannot hide a valid edge behind it, and
    neighbours past the first window are not silently omitted.

    A window can hold more confirmed endpoints than ``want``. The walk
    remembers, for each confirmed endpoint, the triple row it was first seen
    at, so a read that stops part-way through a window resumes at the *first
    unreturned* endpoint rather than past the whole window: an endpoint
    returned at row ``n`` is re-read on the next call only as a duplicate the
    caller already saw, and an endpoint omitted because ``want`` was reached
    inside this window is the first row the next call sees. Resuming past the
    window instead would drop those omitted endpoints entirely.

    Returns ``(edges, truncated, resume)``. ``truncated`` is ``True``
    whenever confirmed endpoints are omitted — whether the walk stopped at a
    cap (:data:`_MAX_TRIPLES_PER_READ` rows read, or
    :data:`_MAX_CONFIRMED_ENDPOINTS` endpoints collected) or the requested
    ``want`` was smaller than the confirmed set. ``resume`` is the per-
    predicate cursor positions (``None`` when nothing was left out): a list
    of ``(predicate, offset)`` pairs, one per requested predicate, in
    predicate order — each pair is that predicate's own next unread row, so a
    resumed read replays each pass from its own position and neither re-reads
    a finished pass nor skips an unread one. ``starts`` is the per-predicate
    resume positions a previous cursor carried (a fresh read passes ``None``
    and every pass starts at zero).
    """
    side = "object" if direction == "outbound" else "subject"
    stop_at = min(want, _MAX_CONFIRMED_ENDPOINTS)
    # Edges in walk order: one entry per predicate pass, in predicate order,
    # each holding that pass's confirmed edges in graph order and its own
    # next unread row. The pass is the unit of resumption, so a cursor never
    # carries one pass's row offset under another pass's name.
    passes: list[_EdgePass] = []
    # (predicate, endpoint) -> edge. The key carries the predicate so two
    # predicates pointing at the same endpoint are both reported — a wikilink
    # and a typed edge to the same page are different relationships, and
    # collapsing them would drop one. A pass de-duplicates against every
    # earlier pass, so one endpoint is reported once per predicate.
    seen: set[tuple[str, str]] = set()
    # The row budget is spent by this read only, and per predicate pass: a
    # cursor resumes a walk that a previous read cut at the cap, so the rows a
    # previous read consumed are not charged against this one — otherwise a
    # crawl would stall once the rows it had already read added up to the cap.
    # Each pass gets the budget in full, because one pass's unread remainder is
    # exactly what the next continuation exists to read: charging a pass for
    # the rows an earlier pass read would leave it no window to read at all,
    # and the read would report an incomplete neighbourhood as complete.
    for predicate in predicates:
        # Walk each predicate in its own window pass, so the predicate of
        # every returned edge is the one this pass asked for. A resumed read
        # replays each pass from the position its own cursor carries; a fresh
        # read starts every pass at zero.
        start = (starts or {}).get(predicate, 0)
        offset = start
        edges: list[dict[str, Any]] = []
        edge_rows: list[int] = []
        read = 0
        while read < _MAX_TRIPLES_PER_READ:
            window = min(_TRIPLE_WINDOW_MAX, _MAX_TRIPLES_PER_READ - read)
            window_start = offset
            response = await _rest_get(
                "/v1/kg/triples",
                params={
                    "predicate": predicate,
                    "namespace": scope,
                    "limit": window,
                    "offset": offset,
                    **filters,
                },
            )
            triples = response.get("triples") if isinstance(response, dict) else None
            page = [row for row in triples if isinstance(row, dict)] if isinstance(triples, list) else []
            total = _reported_total(response)
            read += len(page)
            offset += len(page)
            found = pinakes_query.link_triples(page, direction=direction, predicates=(predicate,))
            kept = await _confirm_corpus_pages(scope, found, side)
            # Map each endpoint to the row it first appeared at in this window.
            first_row: dict[str, int] = {}
            for index, row in enumerate(page):
                for edge in pinakes_query.link_triples([row], direction=direction, predicates=(predicate,)):
                    first_row.setdefault(edge[side], window_start + index)
            for edge in kept:
                key = (predicate, edge[side])
                if key in seen:
                    continue
                seen.add(key)
                edges.append(edge)
                edge_rows.append(first_row.get(edge[side], window_start))
            # This pass's own first unread row, so a walk cut inside it
            # resumes at the row it has not read yet. ``offset`` is the row
            # *after* the last one read, which is one past the first unread
            # row; carrying it as the resume position would skip that row.
            first_unread = window_start + len(page)
            if len(page) < window or (total is not None and offset >= total):
                # This window came back short of what was asked for, or the
                # endpoint's reported total proves no unread row follows it:
                # this pass's own graph is exhausted, so the pass is read in
                # full and the next pass continues. A window of zero rows is
                # not this case unless the graph really is exhausted — an
                # empty window under a cap that stopped the walk says nothing
                # about the rows behind it, and marking the pass finished
                # would drop them, because a finished pass is never walked
                # again.
                if page or (total is not None and offset >= total):
                    passes.append(_EdgePass(predicate, edges, edge_rows, first_unread, complete=True))
                    break
                # A full window came back empty while the endpoint still
                # reports rows behind it. The window cannot be read any
                # further, so the read stops here and says it is truncated
                # rather than claiming a predicate finished that was never
                # walked to its end; the pass resumes at the row it stopped
                # at.
                passes.append(_EdgePass(predicate, edges, edge_rows, first_unread, complete=False))
                return _page_of(passes, stop_at, resume_from=predicate)
            if sum(len(item.edges) for item in passes) + len(edges) >= stop_at:
                # ``want`` was reached inside a window that may still have rows
                # behind it. That window can hold more confirmed endpoints than
                # ``want``, and the rows after it can hold more still, so the
                # read stops here and resumes at the first unread row instead
                # of claiming the set is whole: the resumed read re-confirms at
                # most the endpoints already returned and never skips an
                # omitted one. This pass resumes at its own first unread row;
                # every other pass keeps its own position, so a pass already
                # read in full is not rewound and a pass not yet reached is not
                # skipped.
                passes.append(_EdgePass(predicate, edges, edge_rows, first_unread, complete=False))
                return _page_of(passes, stop_at, resume_from=predicate)
        else:
            # The row cap (:data:`_MAX_TRIPLES_PER_READ`) stopped this pass
            # while windows were still full. Confirmed endpoints from those
            # windows are all reported, but the unread remainder may hold
            # more, so the read is reported as truncated and resumes at the
            # first unread row of the pass that was cut. Every other pass
            # keeps its own position, so the passes behind the cut are neither
            # rewound behind rows already reported nor skipped.
            passes.append(_EdgePass(predicate, edges, edge_rows, first_unread, complete=False))
            return _page_of(passes, stop_at, resume_from=predicate)
        # This predicate pass ended without omitting anything: it is read in
        # full, and the next pass continues.
    # Every predicate pass finished: the graphs were read to their ends, so
    # there is no unread row left anywhere to resume from.
    return _page_of(passes, stop_at)


def _reported_total(response: Any) -> int | None:
    """Return the row total an endpoint reported for the whole read, if any.

    The graph read is paged, so the only way to prove that a full window was
    also the last one without a speculative extra read is the total the
    endpoint returns beside the page. A response without a usable total
    proves nothing and is reported as ``None`` rather than guessed.
    """
    if not isinstance(response, dict):
        return None
    total = response.get("total")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        return None
    return total


@dataclass(frozen=True)
class _EdgePass:
    """One predicate's window pass through a graph read.

    A pass is the unit of resumption: it owns the edges read under its
    predicate, the row each edge was first confirmed at, the row its own
    graph walk stopped at, and whether that walk reached the end of the
    predicate's graph. Keeping the position with the pass it belongs to is
    what stops a row offset from being carried under another predicate's
    name on a resumed read.
    """

    predicate: str
    edges: list[dict[str, Any]]
    #: Row offset (within the predicate's graph) each edge was first
    #: confirmed at, parallel to ``edges``. Used to compute a resume cursor
    #: when the walk completed but more edges were collected than the caller
    #: asked for.
    edge_rows: list[int]
    next_row: int
    complete: bool


def _page_of(
    passes: list[_EdgePass],
    stop_at: int,
    *,
    resume_from: str | None = None,
) -> tuple[list[dict[str, Any]], bool, list[tuple[str, int]] | None]:
    """Return the first ``stop_at`` confirmed edges and where to resume.

    Edges are reported in walk order — each predicate's pass in the order the
    read asked for its predicates, and inside a pass in graph order — so the
    caller sees the graph as it was walked and the predicate of every edge is
    the one its pass asked for.

    ``resume_from`` names the pass the walk stopped inside. When it is given
    the walk left rows unread, so every collected edge is returned and the
    read resumes from one ``(predicate, offset)`` position per pass: the pass
    that stopped carries the row it stopped at, a pass read in full carries
    the row its own graph ended at, and a pass the walk never reached carries
    the position its cursor carried. The next call therefore replays each pass
    from its own position and neither re-reads a finished pass nor skips an
    unread one.

    Without ``resume_from`` every pass ran to the end of its predicate graph.
    When more than ``stop_at`` endpoints were collected the read is still
    reported as truncated — endpoints were omitted — and a cursor is issued
    that carries the row offset of the first unreturned edge under every
    requested predicate. A resumed read replays each pass from that offset
    and de-duplicates against the confirmed set, so already-returned
    endpoints are re-read only as duplicates and no omitted endpoint is
    skipped. When nothing is left out the read is complete.
    """
    edges: list[dict[str, Any]] = []
    kept = 0
    reached: list[_EdgePass] = []
    # Track which pass contains the first unreturned edge and its row offset.
    first_unreturned_pass: _EdgePass | None = None
    first_unreturned_row: int | None = None
    for item in passes:
        reached.append(item)
        if kept >= stop_at:
            # This pass is entirely after the cutoff: all its edges are
            # unreturned. Record the first one for the cursor.
            if first_unreturned_pass is None and item.edges:
                first_unreturned_pass = item
                first_unreturned_row = item.edge_rows[0]
            # Keep scanning through empty passes to catch any non-empty ones.
            continue
        room = stop_at - kept
        if len(item.edges) > room:
            # This pass straddles the cutoff: some edges are returned, the
            # rest are unreturned. The first unreturned edge is at index
            # ``room`` in this pass.
            first_unreturned_pass = item
            first_unreturned_row = item.edge_rows[room]
        edges.extend(item.edges[:room])
        kept += min(len(item.edges), room)
    if resume_from is not None:
        # The passes the walk reached carry their own next unread row: the
        # pass it stopped in holds the row it stopped at, and the passes read
        # in full hold the rows their own graphs ended at. A pass the walk
        # never reached is left off the cursor — it has no position of its
        # own yet, and issuing one would advance it past rows it has never
        # seen; the next read walks it from the start instead.
        resume = [(item.predicate, item.next_row) for item in reached]
        return edges, True, resume
    if first_unreturned_pass is not None and first_unreturned_row is not None:
        # All graphs were read to their ends, but more edges were collected
        # than ``stop_at``. Build a cursor that carries each predicate's
        # correct resume position:
        #   - Predicates before the first unreturned edge carry the row their
        #     graph ended at (they are complete).
        #   - The predicate containing the first unreturned edge carries that
        #     edge's row offset.
        #   - Predicates after it carry zero (they have not been walked yet).
        # A resumed read replays each pass from that position, so a pass
        # already read in full is not rewound and a pass not yet reached is
        # not skipped.
        cursor_positions: dict[str, int] = {}
        seen_first_unreturned = False
        for item in passes:
            if seen_first_unreturned:
                # Predicates after the cutoff have not been walked yet.
                cursor_positions[item.predicate] = 0
            elif item is first_unreturned_pass:
                # This pass contains the first unreturned edge.
                cursor_positions[item.predicate] = first_unreturned_row
                seen_first_unreturned = True
            else:
                # Predicates before the cutoff are read in full; carry the
                # row their own graph ended at.
                cursor_positions[item.predicate] = item.next_row
        resume = [(item.predicate, cursor_positions[item.predicate]) for item in passes]
        return edges, True, resume
    if kept < sum(len(item.edges) for item in passes):
        # Should not reach here if the logic above is correct, but guard
        # anyway: truncated with no cursor would lose the resume position.
        return edges, True, None
    return edges, False, None


async def tool_get_concept(
    slug: str,
    namespace: str | None = None,
    cursor: str | None = None,
    edge_types: Sequence[str] | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Return one page with its outbound neighbours.

    Neighbours are derived from the page's own outbound edges — the index
    stores no inverse — so this never drifts a neighbour's graph when one
    page is edited. The page must be a page memory inside the resolved
    corpus; a slug that exists only in another corpus is ``found: false``.

    By default the neighbours are the page's ``links_to`` wikilinks. The
    ``edge_types`` argument widens the read to the typed page edges
    (``cites`` / ``supersedes`` / ``part_of``) as well, or restricts it to
    the named types; every returned edge carries the ``predicate`` it was
    read under, so a typed edge is never mistaken for a wikilink.

    ``cursor`` resumes a read that was reported as truncated: an opaque
    continuation token that carries the triple offset past the neighbours
    already returned. A cursor is replayed only against the same corpus
    scope, the same page, the same edge direction and the same edge-type
    window; any other combination is refused rather than applied.
    ``next_cursor`` is ``None`` only when the neighbourhood was read in
    full; ``truncated`` is ``True`` whenever confirmed endpoints are omitted
    from this page.
    """
    canonical = normalize_slug(slug)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, slug=canonical, neighbours=[])
    window = _edge_type_window(edge_types)
    payload = _decode_cursor(cursor, label="cursor") if cursor is not None else {}
    starts = _cursor_starts(payload, window=window, side="object", slug=canonical)
    rows = _rows(
        await _rest_get(
            "/v1/memories",
            params=_page_params(scope, limit=1, extra={pinakes_query.SLUG_KEY: canonical}),
        )
    )
    if not rows:
        return _empty(scope, slug=canonical, neighbours=[])
    links, truncated, resume = await _linked_edges(
        scope=scope,
        direction="outbound",
        want=_MAX_CONFIRMED_ENDPOINTS,
        starts=starts,
        predicates=window,
        subject=canonical,
    )
    out: dict[str, Any] = {
        "found": True,
        "namespace": scope,
        "slug": canonical,
        "article": _article(rows[0]),
        "neighbours": _distinct_endpoints(links, "object"),
        "links": links,
        "count": len(links),
        "truncated": truncated,
    }
    if resume is not None:
        out["next_cursor"] = _encode_cursor(
            {"p": [[p, o] for p, o in resume], "side": "object", "slug": canonical, "et": list(window)}
        )
    return out


def _distinct_endpoints(links: list[dict[str, Any]], side: str) -> list[str]:
    """Return the confirmed endpoints of an edge list, de-duplicated in order.

    Two predicates can point at the same page — a wikilink and a typed edge
    to one page are different relationships — so the edge list can name the
    same endpoint twice. The neighbour / backlink listing reports each page
    once, in the order its first edge was read; the full edge list still
    carries every relationship.
    """
    seen: list[str] = []
    for edge in links:
        endpoint = edge.get(side)
        if isinstance(endpoint, str) and endpoint not in seen:
            seen.append(endpoint)
    return seen


def _is_slug(value: object) -> bool:
    """Whether ``value`` names a page slug (the syntax check only)."""
    if not isinstance(value, str):
        return False
    try:
        normalize_slug(value)
    except ValueError:
        return False
    return True


async def _confirm_corpus_pages(scope: str, edges: list[dict[str, Any]], side: str) -> list[dict[str, Any]]:
    """Keep only the edges whose reported endpoint is a page in ``scope``.

    Two checks decide whether an endpoint is a page: a syntax check, because
    both sides of a page edge are slugs and an endpoint that does not
    normalise cannot be one, and a membership check, because an edge can
    outlive the page it points at — a page removed from disk is deleted with
    its own outbound edges, but an edge written by another page still names
    the old slug. Each endpoint that passes the syntax check is re-read as a
    page memory inside the resolved corpus, and an edge naming a slug that
    is not one (a dangling edge, a deleted page, or a slug that only exists
    in another corpus) is dropped rather than reported as a neighbour or a
    backlink.
    """
    well_formed = [edge for edge in edges if _is_slug(edge[side])]
    distinct = sorted({edge[side] for edge in well_formed})
    confirmed: set[str] = set()
    for slug in distinct:
        rows = _rows(
            await _rest_get(
                "/v1/memories",
                params=_page_params(scope, limit=1, extra={pinakes_query.SLUG_KEY: slug}),
            )
        )
        if rows and pinakes_query.page_slug(rows[0]) == slug:
            confirmed.add(slug)
    return [edge for edge in well_formed if edge[side] in confirmed]


async def tool_trace_lineage(
    slug: str,
    namespace: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
    edge_types: Sequence[str] | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Return the pages that link *to* ``slug`` (derived backlinks).

    A backlink is a query, not stored state: the read lists the page edges
    whose ``object`` is the slug and reports their ``subject`` side. The
    target page must exist inside the resolved corpus first, so a slug that
    lives in a foreign corpus cannot be probed for its inbound edges.

    By default the read covers ``links_to`` wikilinks. The ``edge_types``
    argument widens it to the typed page edges (``cites`` / ``supersedes`` /
    ``part_of``) as well, or restricts it to the named types; every returned
    edge carries the ``predicate`` it was read under, so a typed edge is
    never mistaken for a wikilink. Backlinks are derived the same way for
    every edge type — no inverse edge is ever stored.

    ``cursor`` resumes a read that was reported as truncated: an opaque
    continuation token that carries the triple offset past the backlinks
    already returned. A cursor is replayed only against the same corpus
    scope, the same page, the same edge direction and the same edge-type
    window; any other combination is refused rather than applied.
    ``next_cursor`` is ``None`` only when no confirmed backlink was left out
    — whether by the ``limit`` or by a read cap — and ``truncated`` is
    ``True`` whenever backlinks are omitted.
    """
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=MCP_DEFAULT_LIMIT_MAX)
    canonical = normalize_slug(slug)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, slug=canonical, backlinks=[])
    window = _edge_type_window(edge_types)
    payload = _decode_cursor(cursor, label="cursor") if cursor is not None else {}
    starts = _cursor_starts(payload, window=window, side="subject", slug=canonical)
    rows = _rows(
        await _rest_get(
            "/v1/memories",
            params=_page_params(scope, limit=1, extra={pinakes_query.SLUG_KEY: canonical}),
        )
    )
    if not rows:
        return _empty(scope, slug=canonical, backlinks=[])
    links, truncated, resume = await _linked_edges(
        scope=scope,
        direction="backlinks",
        want=limit,
        starts=starts,
        predicates=window,
        object=canonical,
    )
    out: dict[str, Any] = {
        "found": True,
        "namespace": scope,
        "slug": canonical,
        "backlinks": _distinct_endpoints(links, "subject"),
        "links": links,
        "count": len(links),
        "truncated": truncated,
    }
    if resume is not None:
        out["next_cursor"] = _encode_cursor(
            {"p": [[p, o] for p, o in resume], "side": "subject", "slug": canonical, "et": list(window)}
        )
    return out


# ── 3.5 sources ────────────────────────────────────────────────────────────


def _encode_source_cursor(scope: str, source_type: str | None, consumed: int) -> str:
    """Encode a stateless source-listing continuation.

    The cursor holds no corpus data and no row state: only the corpus, the
    normalized source type and the count of distinct sources already consumed.
    A continuation re-derives the source set from one bounded scan from the
    start, so the count is all it needs to resume the listing. Because the
    payload is a few small values, the cursor never grows with the corpus.
    """
    encoded = _encode_cursor({"ns": scope, "o": consumed, "st": source_type})
    if len(encoded) > _SOURCE_CURSOR_MAX_LENGTH:
        # A source cursor is a few small values, so this cannot happen for a
        # well-formed request; guard the decode limit symmetrically anyway.
        raise ValueError("source cursor exceeds the maximum length")
    return encoded


def _source_cursor_offset(payload: dict[str, Any], *, scope: str, source_type: str | None) -> int:
    """Return the distinct-source offset a source-listing cursor addresses.

    A cursor is positional only inside the listing it was issued for: one
    issued for another corpus, or for a different ``source_type`` (including a
    cursor that bound a type while the request does not, or vice versa), is
    refused rather than read as a position in a different listing.
    """
    if payload.get("ns") != scope:
        raise ValueError("cursor does not match this corpus")
    if payload.get("st") != source_type:
        raise ValueError("cursor source_type mismatch")
    consumed = payload.get("o")
    if isinstance(consumed, bool) or not isinstance(consumed, int) or consumed < 0:
        raise ValueError("cursor is not a valid continuation cursor")
    return consumed


async def _group_sources(
    scope: str,
    *,
    extra: dict[str, str] | None,
) -> tuple[dict[str, dict[str, Any]], bool, int]:
    """Group page rows of one corpus under their raw source, from the start.

    The scan is bounded by :data:`pinakes_query.MAX_ARTICLES_PER_READ` rows and
    reads in :data:`_SCAN_WINDOW_MAX` windows. The reduction is stateless: each
    call starts at row zero and builds the distinct source set from the rows it
    sees. The caller decides how many distinct sources to skip and how many to
    return.

    A source whose pages straddle the scan boundary is not duplicated: it is
    folded into one entry and its article list only carries the pages the
    bounded scan actually read. On a completed scan its article list is the
    whole corpus's pages for that source.

    Returns ``(sources, completed, rows_read)``. ``sources`` maps source
    reference to ``{source, source_type, articles, first_id}`` where
    ``first_id`` is the source's first page id (the ordering tiebreaker), so a
    source reference that ties on nothing else orders by its first page id. ``completed`` is ``True``
    when the scan reached the end of the corpus (last window short or total
    reached); ``False`` when the scan cap was hit with rows unread. ``rows_read``
    is the number of rows consumed by the scan.
    """
    sources: dict[str, dict[str, Any]] = {}
    read = 0
    position = 0
    while read < pinakes_query.MAX_ARTICLES_PER_READ:
        window = min(_SCAN_WINDOW_MAX, pinakes_query.MAX_ARTICLES_PER_READ - read)
        params = _page_params(scope, limit=window, offset=position, extra=extra)
        response = await _rest_get("/v1/memories", params=params)
        page = _rows(response)
        for index, row in enumerate(page):
            _source_entry(sources, row, position=position + index)
        read += len(page)
        position += len(page)
        total = _reported_rows_total(response)
        if len(page) < window or (total is not None and position >= total):
            return sources, True, position
    # Loop exited because read reached the scan cap with rows unread.
    return sources, False, position


def _source_entry(sources: dict[str, dict[str, Any]], row: dict[str, Any], *, position: int) -> str | None:
    """Fold one page row into the per-source reduction and return its key.

    ``position`` is the row's place in the ordered scan; a source keeps the
    position of its first page so the corpus ordering (source reference, then
    first page id) is reproduced exactly on every call.
    """
    metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
    ref = metadata.get(pinakes_query.SOURCE_REF_KEY)
    if not isinstance(ref, str) or not ref:
        return None
    slug = pinakes_query.page_slug(row)
    entry = sources.setdefault(
        ref,
        {
            "source": ref,
            "source_type": metadata.get(pinakes_query.SOURCE_TYPE_KEY),
            "articles": [],
            # The ordering tiebreaker is the source's first page id, as the
            # module docstring promises: a source sorts after a source whose
            # first page id is smaller. The scan reads pages in page-id order,
            # so the first page a source is seen at is its smallest page id.
            # A row without a usable page id falls back to its scan position,
            # kept below any page id so the order stays total and deterministic.
            "first_id": (0, slug) if slug is not None else (1, str(position)),
        },
    )
    if entry.get("source_type") is None:
        entry["source_type"] = metadata.get(pinakes_query.SOURCE_TYPE_KEY)
    if slug is not None and slug not in entry["articles"]:
        entry["articles"].append(slug)
    return ref


def _reported_rows_total(response: Any) -> int | None:
    """Return the row total a memory-list read reported, if any.

    The source listing reduces corpus rows, so the only way to prove that a
    full window was also the last row without a speculative extra read is the
    total the endpoint returns beside the page. A response without a usable
    total proves nothing and is reported as ``None`` rather than guessed.
    """
    if not isinstance(response, dict):
        return None
    total = response.get("total")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        return None
    return total


def _frame_source_entry(entry: dict[str, Any]) -> dict[str, Any]:
    """Frame the raw source reference of one listing entry, in place.

    The source reference is free-form publisher text stamped at ingest, so it
    crosses the untrusted-data boundary exactly as a title does, through the
    same helper (:func:`_frame_article`). Framing happens at the output
    boundary, after the reduction has keyed and ordered the entries by their
    bare reference, so the boundary is applied once and never to an already
    framed value. The internal ordering key ``first_id`` is dropped here: it
    orders the reduction and is never part of the wire shape.
    """
    entry.pop("first_id", None)
    return _frame_article(entry)


async def tool_list_sources(
    namespace: str | None = None,
    source_type: str | None = None,
    limit: int = 50,
    offset: int = 0,
    cursor: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """List the raw sources one corpus was compiled from.

    Each page memory records the source it came from; this verb reduces the
    pages to one entry per source so an agent can cite *what* the corpus was
    built from, not just the compiled page. ``source_type`` narrows the read
    to one kind of source (``pdf``, ``note``, ``url``, ...). Each returned
    source reference is framed as untrusted reference data, like a title.

    The page rows are read in bounded windows and reduced to distinct sources
    *before* pagination, so a source whose pages span several windows is
    listed once, never once per window. ``offset`` skips that many distinct
    sources into the current window.

    A single call scans at most :data:`pinakes_query.MAX_ARTICLES_PER_READ`
    rows, and the listing is stateless — no corpus data is carried between
    calls:

    * each call re-derives the distinct sources by one ordered, bounded scan
      from the start (stable order by source reference, then first page id),
      skips ``offset`` distinct sources and returns up to ``limit``;
    * ``next_offset`` holds only the corpus, the normalized ``source_type``
      and the count of distinct sources consumed. It is bound to the corpus
      and the ``source_type``, so a cursor from another listing is refused,
      and it carries no corpus data, so its size does not grow with the
      corpus or the number of pages;
    * if the scan reaches the cap with rows unread, the listing is bounded:
      it lists the sources the scan grouped, sets ``truncated`` ``True`` and
      omits ``total`` because the whole source set was not read. On a
      completed scan ``total`` is the whole source count, including sources an
      ``offset`` skipped past.
    """
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=MCP_DEFAULT_LIMIT_MAX)
    offset = _bounded_int(offset, label="offset", minimum=0, maximum=MCP_OFFSET_MAX)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, sources=[], count=0)

    normalized_source_type = pinakes_query.bound_source_type(source_type) if source_type is not None else None

    # A cursor carries no corpus data: only the distinct-source count already
    # consumed, bound to the corpus and the normalized source type so a cursor
    # issued for one listing is refused for another.
    if cursor is not None:
        if isinstance(cursor, str) and len(cursor) > _SOURCE_CURSOR_MAX_LENGTH:
            raise ValueError(f"cursor must be at most {_SOURCE_CURSOR_MAX_LENGTH} characters")
        payload = _decode_cursor(cursor, label="cursor")
        start_offset = _source_cursor_offset(payload, scope=scope, source_type=normalized_source_type)
    else:
        start_offset = offset

    extra = None
    if normalized_source_type is not None:
        extra = {pinakes_query.SOURCE_TYPE_KEY: normalized_source_type}

    grouped, completed, rows_read = await _group_sources(scope, extra=extra)
    ordered = sorted(
        grouped.values(),
        key=lambda entry: (entry["source"], entry["first_id"]),
    )

    window = ordered[start_offset : start_offset + limit]
    consumed = start_offset + len(window)

    out: dict[str, Any] = {
        "found": True,
        "namespace": scope,
        "sources": [_frame_source_entry(dict(entry)) for entry in window],
        "count": len(window),
        "limit": limit,
        "offset": start_offset,
    }

    if completed:
        # The whole corpus was scanned, so the source set is settled and the
        # total is every source, including those an ``offset`` skipped past.
        out["total"] = len(ordered)
        out["truncated"] = consumed < len(ordered)
        if consumed < len(ordered):
            out["next_offset"] = _encode_source_cursor(scope, normalized_source_type, consumed)
            out["resume"] = {"article_offset": None, "offset": consumed}
        else:
            out["next_offset"] = None
            out["resume"] = {"article_offset": None, "offset": None}
        return out

    # The scan cap was hit with rows unread: the page lists are partial and
    # the source set is only what the bounded scan grouped. The listing is
    # reported as truncated without a total.
    out["truncated"] = True
    if window:
        out["next_offset"] = _encode_source_cursor(scope, normalized_source_type, consumed)
        out["resume"] = {"article_offset": rows_read, "offset": consumed}
    else:
        # No grouped source lies at or past ``offset`` in this bounded scan, so
        # there is no further page within the grouped set; the listing is
        # exhausted here and stays truncated without a total. Report the
        # resume offset as ``None`` so a caller cannot mistake this for a page
        # still to fetch.
        out["next_offset"] = None
        out["resume"] = {"article_offset": rows_read, "offset": None}
    return out


# ── 7. trust (P5) ──────────────────────────────────────────────────────────


#: Metadata keys of the source trust record. They travel in the recorded
#: source metadata, which is also what the publish gate reads. The source
#: reference and its type travel with them: a tier with no source to attach to
#: is not a statement about anything, so the attribution path needs both.
_TRUST_RECORD_KEYS = (SOURCE_TIER_KEY, ATTRIBUTION_KEY, "source", "source_type")


def _trust_metadata(row: dict[str, Any]) -> dict[str, Any]:
    """Return the source metadata of one page row: the trust record and its source.

    Page text never contributes: the record is built from the metadata the
    compiler wrote, and only the keys the trust gate reads -- the tier, the
    provenance record, and the source reference they attach to -- are copied.
    """
    metadata = row.get("metadata")
    if not isinstance(metadata, dict):
        return {}
    return {key: metadata[key] for key in _TRUST_RECORD_KEYS if key in metadata}


def _trust_view(scope: str, slug: str, metadata: dict[str, Any]) -> dict[str, Any]:
    """Describe the trust state of one page without exposing page text."""
    tier, record = resolve_source_tier(metadata)
    return {
        "found": True,
        "namespace": scope,
        "slug": slug,
        "source_tier": tier,
        "source": metadata.get("source") if isinstance(metadata.get("source"), str) else None,
        "source_type": metadata.get("source_type") if isinstance(metadata.get("source_type"), str) else None,
        "attribution": record,
    }


async def _read_page_source_metadata(scope: str, slug: str) -> dict[str, Any] | None:
    """Read one page's stored source metadata through the memory-list read.

    The read is pinned to one corpus and two exact metadata matches, the same
    path every other wiki verb uses. ``None`` means the page is not in the
    corpus.
    """
    params = _page_params(scope, limit=1, extra={pinakes_query.SLUG_KEY: slug})
    response = await _rest_get("/v1/memories", params=params)
    rows = _rows(response)
    if not rows:
        return None
    return _trust_metadata(rows[0])


async def tool_get_source_trust(
    slug: str,
    namespace: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Report the source tier recorded for one page and whether it may publish.

    The answer is a decision about the page's *source*, not its content: the
    tier, the reviewer provenance behind it (if any), and the stable reason
    code the publish gate would return for the caller asking now. Page text is
    never read here, so text inside an imported page cannot change the answer.
    """
    canonical_slug = normalize_slug(slug)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, slug=canonical_slug, source_tier=None, attribution=None, publish=None)
    metadata = await _read_page_source_metadata(scope, canonical_slug)
    if metadata is None:
        return _empty(scope, slug=canonical_slug, source_tier=None, attribution=None, publish=None)
    view = _trust_view(scope, canonical_slug, metadata)
    # Report the decision as a trusted reviewer would get it after attesting
    # the source: the verb states what *could* be published, not that this
    # caller has attested. A trusted source is approved regardless.
    decision = evaluate_publish(
        PublishRequest(
            namespace=scope,
            slug=canonical_slug,
            reviewer=user.user_id if user is not None else None,
            role=user.role if user is not None else None,
            attest_source=True,
        ),
        metadata,
    )
    view["publish"] = {
        "approved": decision.approved,
        "reason": decision.reason,
        "detail": decision.detail,
    }
    return view


async def tool_attribute_source(
    slug: str,
    tier: str,
    namespace: str | None = None,
    source: str | None = None,
    source_type: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Plan a source tier attribution for one page (P5) and report the result.

    The tier is validated exactly as the compiler path validates it (see
    :func:`mnemos.domain.pinakes.trust.plan_attribution`): a page's first
    trusted tier must be an identified reviewer's attestation, and the first
    raise is one step. The attestation names the caller's identity and the
    exact source, so the same record can be persisted by the review lifecycle
    and later read back by the publish gate — rather than trusting a claim
    written into page text.

    A refused plan returns ``recorded: false`` with the stable reason code.
    An accepted plan returns the tier the page would carry and
    ``persisted: false``: the verb reports a decision, and the write is the
    lifecycle's ``attribute_source`` on the caller's transaction.

    A caller with no principal on the transport has nothing to attest with, so
    the attribution is refused rather than recorded as anonymous.

    Every return path carries the same keys -- ``found``, ``namespace``,
    ``slug``, ``source_tier``, ``attribution``, ``recorded``, ``persisted``,
    ``reason`` and ``detail`` -- so a client can read the decision without
    probing which flavour it got. ``persisted`` is always False here: this verb
    reports a decision, and the write is the lifecycle's ``attribute_source``
    on the caller's transaction.
    """
    canonical_slug = normalize_slug(slug)
    try:
        requested_tier = normalize_tier(tier)
    except ValueError:
        # ``normalize_tier`` rejects an unknown label with a message naming the
        # supported tiers; report that as a stable refusal. The message is
        # rebuilt here rather than bound with ``as`` so the tool body stays a
        # plain expression the module's static check can follow.
        return {
            "found": True,
            "namespace": None,
            "slug": canonical_slug,
            "source_tier": None,
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": "trust_tier_unknown",
            "detail": f"source tier must be one of: {', '.join(SOURCE_TIERS)}",
        }
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return {
            "found": False,
            "namespace": None,
            "slug": canonical_slug,
            "source_tier": None,
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": None,
            "detail": "",
        }
    if user is None or not user.user_id:
        return {
            "found": True,
            "namespace": scope,
            "slug": canonical_slug,
            "source_tier": None,
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": "not_authorized",
            "detail": "attribution requires an identified caller",
        }
    metadata = await _read_page_source_metadata(scope, canonical_slug)
    if metadata is None:
        return {
            "found": False,
            "namespace": scope,
            "slug": canonical_slug,
            "source_tier": None,
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": None,
            "detail": "",
        }
    try:
        patch, reason, detail = plan_attribution(
            TierAttribution(
                namespace=scope,
                slug=canonical_slug,
                tier=requested_tier,
                recorded_by=user.user_id,
                origin=ATTRIBUTION_REVIEWER,
                source=source,
                source_type=source_type,
            ),
            metadata,
        )
    except ValueError:
        # ``plan_attribution`` raises here only when the page names no source
        # reference and none was supplied, so there is nothing to attach the
        # tier to. That is a missing-reference refusal, not a tier-elevation
        # refusal: the caller was identified and may have had authority, but
        # the source is absent. The registered code for that case is
        # ``TRUST_SOURCE_MISSING``; ``TRUST_TIER_NOT_ELEVATED`` is reserved for
        # anonymous or non-reviewer attributions that try to raise a tier, and
        # reporting this with it would send a caller matching on the reason to
        # the wrong fix.
        return {
            "found": True,
            "namespace": scope,
            "slug": canonical_slug,
            "source_tier": resolve_source_tier(metadata)[0],
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": TRUST_SOURCE_MISSING,
            "detail": "the page names no source reference to attribute a tier to",
        }
    if reason is not None or patch is None:
        return {
            "found": True,
            "namespace": scope,
            "slug": canonical_slug,
            "source_tier": resolve_source_tier(metadata)[0],
            "attribution": None,
            "recorded": False,
            "persisted": False,
            "reason": reason,
            "detail": detail,
        }
    # The preview is reported from the validated patch alone. Persisting the
    # attestation is the review lifecycle's job
    # (``PinakesLifecycle.attribute_source``, which validates the same rule and
    # writes it on the caller's transaction); this verb does not attempt a
    # second write path that the REST surface does not expose.
    updated = dict(metadata)
    updated.update(patch)
    view = _trust_view(scope, canonical_slug, updated)
    return {
        "found": True,
        "namespace": scope,
        "slug": canonical_slug,
        "source_tier": view["source_tier"],
        "attribution": view["attribution"],
        "recorded": False,
        "persisted": False,
        "reason": None,
        "detail": "",
    }


# ── 3.6 answer ─────────────────────────────────────────────────────────────


async def tool_answer_question(
    question: str,
    namespace: str | None = None,
    limit: int = 4,
    mode: str = "semantic",
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Answer a question over one corpus, citing only pages that were read.

    The answer is assembled from the page rows this call actually received:
    each citation carries its slug and a bounded summary, and the citations
    come from a single fenced corpus scope.

    ``mode`` maps onto the REST search contract exactly as it does on
    ``search_articles``: ``semantic`` embeds the query and ``lexical`` runs
    full text only; no other mode is accepted, because there is no third
    request shape to send.

    The page predicate is applied server-side with the page metadata filter
    and the citation limit bounds the search window itself, so non-page
    memories cannot consume it and hide pages that cover the question.

    The verdict is honest about grounding — ``found: false`` when no page in
    the corpus covers the question, and a ``confidence`` equal to the share
    of question terms the cited pages expose, so a thin match is reported as
    thin. Nothing is invented to fill a gap: an uncited sentence would be a
    hallucinated citation.
    """
    text = _validate_question(question)
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=_ANSWER_LIMIT_MAX)
    # No default: an omitted mode is answered by the same lexical path as an
    # explicit one, so the tool does not depend on whatever vector backend a
    # deployment happens to have for its baseline behaviour.
    mode_body = _mode_body(mode if mode is not None else "lexical", label="mode")
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return {
            "found": False,
            "namespace": None,
            "question": text,
            "answer": None,
            "citations": [],
            "confidence": 0.0,
        }
    terms = _question_terms(text)
    if not terms:
        # Only stop words: no content term can ground a citation, so nothing
        # is searched and the answer reports no grounding rather than letting
        # the raw question match any page that repeats a stop word.
        return {
            "found": False,
            "namespace": scope,
            "question": text,
            "answer": None,
            "citations": [],
            "confidence": 0.0,
        }
    body: dict[str, Any] = {
        "query": " ".join(terms),
        "limit": limit,
        "namespace": scope,
        "meta": [f"{key}:{value}" for key, value in pinakes_query.article_metadata_filter().items()],
        **mode_body,
    }
    response = await _rest_post("/v1/memories/search", body)
    candidates = _page_search_rows(response)[:limit]
    citations, confidence = pinakes_query.select_citations(candidates, query=text, limit=limit)
    if not citations:
        return {
            "found": False,
            "namespace": scope,
            "question": text,
            "answer": None,
            "citations": [],
            "confidence": 0.0,
        }
    # The citation body and title are free-form page text, so they cross the
    # untrusted-data boundary exactly as they do on every other projection;
    # the slug stays bare because it is the handle the caller addresses the
    # page by.
    for citation in citations:
        _frame_article(citation)
    answer = " ".join(f"{citation['slug']}: {citation['summary']}" for citation in citations if citation.get("summary"))
    return {
        "found": True,
        "namespace": scope,
        "question": text,
        "answer": answer or None,
        "citations": citations,
        "confidence": confidence,
        "cited_slugs": [citation["slug"] for citation in citations],
    }


# ── V8-P04: the tiered, token-budgeted compiled-record read ─────────────────


async def tool_read_records(
    namespace: str | None = None,
    budget: int = 2000,
    tier: int | None = None,
    state: str | None = None,
    limit: int = 200,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Read compiled records in tiers under a caller-supplied token budget.

    Compiled knowledge is served at three tiers: tier 0 is the index (titles
    and ids), tier 1 adds the one-line summaries, tier 2 returns the full
    cited records — body, claims and provenance. The response states which
    tier was served, the tokens used against the budget, and which items
    were cut; token counting is deterministic and engine-neutral, so the
    same rows and the same budget always produce the same result.

    The namespace is fenced exactly as the wiki verbs fence it: a non-root
    principal may name only its own namespace, root may name any, and a
    transport with no principal may name none. A verb that cannot resolve a
    scope reports ``found: false`` instead of falling through to an unscoped
    read. ``found`` is true when the resolved corpus holds a servable
    record — served as items or named in the cut list — so a corpus whose
    every record the budget cut is not reported as an empty corpus. The
    compiled-record layer is served on every shipped engine; a backend that
    does not advertise it answers the capability error rather than an
    empty result.
    """
    budget = _bounded_int(budget, label="budget", minimum=1, maximum=_TIERED_READ_BUDGET_MAX)
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=_TIERED_READ_LIMIT_MAX)
    if tier is not None:
        tier = _bounded_int(tier, label="tier", minimum=0, maximum=2)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return _empty(None, found=False, records=[], count=0)
    params: dict[str, Any] = {"budget": budget, "limit": limit}
    if tier is not None:
        params["tier"] = tier
    if state is not None:
        params["state"] = state
    response = await _rest_get("/v1/pinakes/records/read", params={"namespace": scope, **params})
    if not isinstance(response, dict):
        response = {}
    # The served text crossed the REST boundary already framed and redacted
    # by the route; the identifiers stay machine-readable as stored. This
    # verb adds no framing of its own — the route owns the read gates.
    items = response.get("items") or []
    cut = response.get("cut") or []
    # ``found`` says the resolved corpus holds a servable record: items the
    # budget served OR items the budget cut but named. A corpus whose every
    # servable record was cut is NOT an empty corpus — reporting it as not
    # found would contradict the cut list this same response carries.
    return {
        "found": bool(items) or bool(cut),
        "namespace": scope,
        "tier": response.get("tier"),
        "budget": response.get("budget"),
        "tokens_used": response.get("tokens_used"),
        "records": items,
        "count": response.get("count") or 0,
        "cut": cut,
        "truncated": bool(response.get("truncated")),
    }


async def tool_export_agent_pack(
    namespace: str | None = None,
    tier: int | None = None,
    state: str | None = None,
    limit: int = 1000,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Export one fenced corpus, inlining entries only under the MCP bound."""
    if tier is not None:
        tier = _bounded_int(tier, label="tier", minimum=0, maximum=2)
    limit = _bounded_int(limit, label="limit", minimum=1, maximum=10_000)
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return {"found": False, "namespace": None, "entries": [], "accounting": {}}
    params: dict[str, Any] = {"namespace": scope, "limit": limit}
    if tier is not None:
        params["tier"] = tier
    if state is not None:
        params["state"] = state
    response = await _rest_get("/v1/pinakes/packs/export", params=params)
    if not isinstance(response, dict):
        response = {}
    entries = response.get("entries")
    manifest = response.get("manifest")
    accounting = response.get("accounting") or {}
    if not isinstance(entries, list) or not isinstance(manifest, dict):
        return {"found": False, "namespace": scope, "manifest": manifest, "accounting": accounting}
    measured = sum(len(str(item.get("content", "")).encode("utf-8")) for item in entries if isinstance(item, dict))
    result = {
        "found": bool(manifest.get("entries")),
        "namespace": scope,
        "tier": manifest.get("tier"),
        "manifest": manifest,
        "accounting": accounting,
    }
    if measured > _AGENT_PACK_INLINE_MAX_BYTES:
        result.update(
            oversized=True, measured_bytes=measured, guidance="Use the CLI or REST export path to retrieve this pack."
        )
    else:
        result["entries"] = entries
    return result


async def tool_compile_records(
    memory_ids: list[str],
    namespace: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Compile raw memories into cited PINAKES records with the configured model (root only, off by default)."""
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return {"found": False, "namespace": None, "records": []}
    ids = [item for item in (memory_ids or []) if isinstance(item, str) and item]
    if not ids:
        return {"found": True, "namespace": scope, "records": [], "error": "memory_ids is required"}
    response = await _rest_post("/v1/pinakes/compile", {"namespace": scope, "memory_ids": ids})
    if not isinstance(response, dict):
        response = {}
    return {
        "found": True,
        "namespace": scope,
        "records": response.get("records") or [],
        "usage": response.get("usage") or {},
    }


async def tool_import_agent_pack(
    manifest: dict[str, Any],
    entries: list[dict[str, Any]],
    namespace: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Import a verified pack into the caller's fenced namespace."""
    scope = _corpus_scope(namespace, user)
    if scope is None:
        return {"found": False, "namespace": None, "outcomes": []}
    files = {
        item.get("path"): item.get("content")
        for item in entries
        if isinstance(item, dict) and isinstance(item.get("path"), str) and isinstance(item.get("content"), str)
    }
    from mnemos.domain.pinakes.agent_pack import verify_pack

    verified = verify_pack(manifest, files)
    if not verified.ok:
        return {
            "found": True,
            "namespace": scope,
            "verified": False,
            "drift_codes": list(verified.drift_codes),
            "outcomes": [],
        }
    response = await _rest_post(
        "/v1/pinakes/packs/import",
        {
            "namespace": scope,
            "manifest": manifest,
            "entries": [{"path": path, "content": content} for path, content in files.items()],
        },
    )
    return response if isinstance(response, dict) else {}


TOOLS: dict[str, dict[str, Any]] = {
    "list_articles": _tool(
        "List the pages of one PINAKES corpus (namespace-scoped).",
        {
            "namespace": {"type": "string", "description": "Corpus namespace to read"},
            "limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": MCP_DEFAULT_LIMIT_MAX},
            "offset": {"type": "integer", "default": 0, "minimum": 0, "maximum": MCP_OFFSET_MAX},
            "source_type": {"type": "string"},
        },
        [],
        tool_list_articles,
    ),
    "search_articles": _tool(
        "Search the pages of one PINAKES corpus (vector + FTS, namespace-scoped).",
        {
            "query": {"type": "string"},
            "namespace": {"type": "string", "description": "Corpus namespace to search"},
            "limit": {"type": "integer", "default": 10, "minimum": 1, "maximum": _SEARCH_LIMIT_MAX},
            "mode": {"type": "string", "enum": ["semantic", "lexical"], "default": "semantic"},
        },
        ["query"],
        tool_search_articles,
    ),
    "get_concept": _tool(
        "Read one PINAKES page and its outbound neighbours (links_to by default; edge_types may add cites/supersedes/part_of).",
        {
            "slug": {"type": "string"},
            "namespace": {"type": "string", "description": "Corpus namespace the slug lives in"},
            "cursor": {
                "type": "string",
                "description": "Continuation token from a truncated read",
            },
            "edge_types": {
                "type": "array",
                "items": {"type": "string", "enum": ["links_to", "cites", "supersedes", "part_of"]},
                "maxItems": 4,
                "description": "Edge predicates to read; default is links_to only",
            },
        },
        ["slug"],
        tool_get_concept,
    ),
    "trace_lineage": _tool(
        "List the pages that link to a PINAKES page (derived backlinks; links_to by default, edge_types may add typed edges).",
        {
            "slug": {"type": "string"},
            "namespace": {"type": "string", "description": "Corpus namespace the slug lives in"},
            "limit": {"type": "integer", "default": 50, "minimum": 1, "maximum": MCP_DEFAULT_LIMIT_MAX},
            "cursor": {
                "type": "string",
                "description": "Continuation token from a truncated read",
            },
            "edge_types": {
                "type": "array",
                "items": {"type": "string", "enum": ["links_to", "cites", "supersedes", "part_of"]},
                "maxItems": 4,
                "description": "Edge predicates to read; default is links_to only",
            },
        },
        ["slug"],
        tool_trace_lineage,
    ),
    "list_sources": _tool(
        "List the raw sources one PINAKES corpus was compiled from.",
        {
            "namespace": {"type": "string", "description": "Corpus namespace to read"},
            "source_type": {"type": "string"},
            "limit": {"type": "integer", "default": 50, "minimum": 1, "maximum": MCP_DEFAULT_LIMIT_MAX},
            "offset": {"type": "integer", "default": 0, "minimum": 0, "maximum": MCP_OFFSET_MAX},
            "cursor": {
                "type": "string",
                "description": "Continuation token from a truncated read",
            },
        },
        [],
        tool_list_sources,
    ),
    "get_source_trust": _tool(
        "Report the source trust tier recorded for one PINAKES page and whether it may publish.",
        {
            "slug": {"type": "string"},
            "namespace": {"type": "string", "description": "Corpus namespace the slug lives in"},
        },
        ["slug"],
        tool_get_source_trust,
    ),
    "attribute_source": _tool(
        "Plan a source trust-tier attribution for one PINAKES page.",
        {
            "slug": {"type": "string"},
            "tier": {"type": "string", "enum": ["external", "imported", "internal", "curated"]},
            "namespace": {"type": "string", "description": "Corpus namespace the slug lives in"},
            "source": {"type": "string"},
            "source_type": {"type": "string"},
        },
        ["slug", "tier"],
        tool_attribute_source,
    ),
    "answer_question": _tool(
        "Answer a question over one PINAKES corpus, citing only the pages read.",
        {
            "question": {"type": "string"},
            "namespace": {"type": "string", "description": "Corpus namespace to answer from"},
            "limit": {"type": "integer", "default": 4, "minimum": 1, "maximum": _ANSWER_LIMIT_MAX},
            "mode": {"type": "string", "enum": ["semantic", "lexical"]},
        },
        ["question"],
        tool_answer_question,
    ),
    "read_records": _tool(
        (
            "Read compiled records in one PINAKES corpus under a token "
            "budget. Tier 0 is the index (titles and ids), tier 1 adds the "
            "one-line summaries, tier 2 returns the full cited records "
            "(body, claims, provenance). The response states the tier "
            "served, the tokens used against the budget, and the items "
            "cut. The namespace is fenced to the caller's scope; a "
            "principal-less transport names no corpus."
        ),
        {
            "namespace": {"type": "string", "description": "Corpus namespace to read"},
            "budget": {
                "type": "integer",
                "default": 2000,
                "minimum": 1,
                "maximum": _TIERED_READ_BUDGET_MAX,
                "description": "Token budget the read serves under",
            },
            "tier": {
                "type": "integer",
                "minimum": 0,
                "maximum": 2,
                "description": "Explicit tier (0 index, 1 summaries, 2 full records); omit for the highest tier the budget carries",
            },
            "state": {
                "type": "string",
                "enum": ["compiled", "verified", "published"],
                "description": "Narrow to one servable lifecycle state",
            },
            "limit": {
                "type": "integer",
                "default": 200,
                "minimum": 1,
                "maximum": _TIERED_READ_LIMIT_MAX,
                "description": "Maximum record window",
            },
        },
        [],
        tool_read_records,
    ),
    "export_agent_pack": _tool(
        "Export one namespace-scoped PINAKES agent pack; large packs point to CLI or REST.",
        {
            "namespace": {"type": "string"},
            "tier": {"type": "integer", "minimum": 0, "maximum": 2},
            "state": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 10000},
        },
        [],
        tool_export_agent_pack,
    ),
    "compile_records": _tool(
        "Compile raw memories into cited PINAKES records with the configured model (root only, off by default).",
        {"memory_ids": {"type": "array", "maxItems": 50, "items": {"type": "string"}}, "namespace": {"type": "string"}},
        ["memory_ids"],
        tool_compile_records,
    ),
    "import_agent_pack": _tool(
        "Import a verified PINAKES agent pack into one namespace.",
        {
            "manifest": {"type": "object"},
            "entries": {"type": "array", "maxItems": 100, "items": {"type": "object"}},
            "namespace": {"type": "string"},
        },
        ["manifest", "entries"],
        tool_import_agent_pack,
    ),
}

__all__ = [
    "TOOLS",
    "tool_answer_question",
    "tool_attribute_source",
    "tool_compile_records",
    "tool_get_concept",
    "tool_get_source_trust",
    "tool_list_articles",
    "tool_list_sources",
    "tool_read_records",
    "tool_search_articles",
    "tool_trace_lineage",
]
