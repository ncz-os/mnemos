"""PINAKES wiki-verb query shapes (roadmap P2: the wiki-semantic verb set).

The derived index holds a corpus as a namespace of page memories plus
``links_to`` knowledge-graph triples between their slugs. The verbs in
``mnemos/mcp/tools/pinakes.py`` are thin readers over that index; the rules
that decide *which* rows a verb may see, and what it reports back, live here
so the REST seam and the MCP seam share one definition.

Three rules shape this module:

* **Bound the scope.** Every verb reads exactly one corpus. A caller either
  names it (and the transport fences that name against the caller's scope)
  or the caller's own namespace is used. There is no unscoped corpus read:
  a verb that cannot resolve a namespace is completed with ``found: false``
  rather than widening to "every corpus".
* **Derive, never store.** Backlinks (``trace_lineage``) and neighbours
  (``get_concept``) are queries over outbound ``links_to`` triples, matching
  the index contract (:mod:`mnemos.domain.pinakes`): a page owns only its own
  outbound edges, so editing one page can never drift a neighbour's graph.
* **Cite only what was read.** ``answer_question`` builds its citations from
  page rows the caller actually received, and decides eligibility on the
  citation text it exposes. A citation is a slug that exists inside the
  corpus scope; nothing is synthesised to make an answer look grounded.
* **Report what was bounded.** A verb that cannot read a whole corpus in one
  call says so: ``total`` is reported only when the read was complete and a
  truncated result carries an explicit ``truncated`` flag plus the
  continuation value that resumes it.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from . import PAGE_TYPE_KEY, PAGE_TYPE_LETTER, SLUG_KEY, is_letter, normalize_slug

#: Predicate under which a page records its outbound ``[[wikilinks]]``.
LINK_PREDICATE = "links_to"

#: The typed page-edge predicates a corpus may carry beyond ``links_to``
#: (PINAKES feature 2.4). A typed edge is a first-class knowledge-graph
#: triple — same schema, same derive-at-query-time backlinks — whose
#: ``predicate`` names the relationship: ``cites`` (the page references
#: another page as a source), ``supersedes`` (the page replaces another),
#: ``part_of`` (the page is a section of another). They are produced from
#: page metadata, never from ``[[wikilink]]`` syntax, which only ever
#: yields ``links_to``.
TYPED_EDGE_PREDICATES: tuple[str, ...] = ("cites", "supersedes", "part_of")

#: Every page-edge predicate the wiki verbs read: the wikilink predicate
#: plus the typed edge predicates. One tuple serves both the read window
#: and the edge normaliser, so the two can never drift.
PAGE_EDGE_PREDICATES: tuple[str, ...] = (LINK_PREDICATE, *TYPED_EDGE_PREDICATES)

#: Metadata key under which a page records a typed edge's target slugs.
#: The value is a list (or a single slug) of page slugs; each becomes one
#: ``subject=<slug> predicate=<key> object=<target>`` triple.
TYPED_EDGE_META_KEYS: tuple[str, ...] = TYPED_EDGE_PREDICATES

#: Metadata key under which a page records the type of source it came from.
SOURCE_TYPE_KEY = "source_type"

#: Metadata key under which a page carries its display title.
TITLE_KEY = "title"

#: Metadata key under which the ingest pipeline stamps the raw source.
SOURCE_REF_KEY = "source"

#: Maximum number of rows a single wiki verb may page through.
MAX_ARTICLES_PER_READ = 500

#: Maximum number of citations an answer may carry.
MAX_ANSWER_SOURCES = 8

#: Maximum length of a returned summary line.
MAX_SUMMARY_LENGTH = 400

#: Matches ``[[slug]]``, ``[[slug|label]]``, ``[[slug#part]]`` and
#: ``[[slug#part|label]]`` inside a page body. The anchor (``#part``) and the
#: label are discarded; only the page part is captured.
_WIKILINK_PATTERN = re.compile(
    r"\[\[([^\[\]|#]{1,200})(?:#[^\[\]|]*)?(?:\|[^\[\]]{0,200})?\]\]"
)


def article_metadata_filter(source_type: str | None = None) -> dict[str, str]:
    """Exact-match metadata filter selecting every page memory.

    The pair list is consumed by ``?meta=key:value``. Namespace scoping is a
    separate filter — this returns the page-shape predicate only.
    """
    pairs = {PAGE_TYPE_KEY: PAGE_TYPE_LETTER}
    if source_type is not None:
        pairs[SOURCE_TYPE_KEY] = bound_source_type(source_type)
    return pairs


def bound_source_type(value: object) -> str:
    """Validate the ``source_type`` a caller wants to filter on."""
    if not isinstance(value, str):
        raise ValueError(
            f"source_type must be a string, got {type(value).__name__}"
        )
    source_type = value.strip().lower()
    if not source_type:
        raise ValueError("source_type must be non-empty")
    if len(source_type) > 64:
        raise ValueError("source_type must be at most 64 characters")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._:/-]*", source_type):
        raise ValueError(
            "source_type must be lowercase alphanumeric words separated by "
            "'-', '_', '.', ':' or '/'"
        )
    return source_type


def page_slug(row: Mapping[str, Any] | None) -> str | None:
    """Return the slug of a page row, or ``None`` for a non-page row."""
    if not isinstance(row, Mapping) or not is_letter(row):
        return None
    metadata = row.get("metadata")
    raw = metadata.get(SLUG_KEY) if isinstance(metadata, Mapping) else None
    if not isinstance(raw, str):
        return None
    try:
        return normalize_slug(raw)
    except ValueError:
        return None


def article_summary(row: Mapping[str, Any], *, limit: int = MAX_SUMMARY_LENGTH) -> dict[str, Any]:
    """Return the citation-bearing projection of one page row.

    The body is summarised on a word boundary (never blind character
    truncation), and always marked ``truncated`` so a consumer can tell a
    short page from a clipped one.
    """
    metadata = row.get("metadata") if isinstance(row.get("metadata"), Mapping) else {}
    content = row.get("content")
    text = content if isinstance(content, str) else ""
    summary = text[:limit]
    if len(text) > limit:
        cut = summary.rfind(" ")
        if cut > 0:
            summary = summary[:cut]
        summary = summary.rstrip()
    out: dict[str, Any] = {
        "slug": page_slug(row),
        "memory_id": row.get("id"),
        "namespace": row.get("namespace"),
        "title": metadata.get(TITLE_KEY) or page_slug(row),
        "summary": summary,
        "truncated": len(text) > len(summary),
    }
    source_type = metadata.get(SOURCE_TYPE_KEY)
    if isinstance(source_type, str):
        out["source_type"] = source_type
    return out


def extract_wikilinks(text: str) -> list[str]:
    """Return the canonical slugs a page body links to, de-duplicated.

    ``[[slug]]`` and ``[[slug|label]]`` both yield ``slug``; an alias or
    anchor (``[[slug#part]]``) yields the page part. Anything that is not a
    valid slug is dropped rather than guessed at.
    """
    seen: list[str] = []
    for match in _WIKILINK_PATTERN.finditer(text or ""):
        candidate = match.group(1).strip()
        try:
            slug = normalize_slug(candidate)
        except ValueError:
            continue
        if slug not in seen:
            seen.append(slug)
    return seen


def link_triples(
    rows: Iterable[Any],
    *,
    direction: str,
    predicates: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Normalise KG rows into page edges, keeping one direction.

    ``direction="outbound"`` reads ``subject=slug`` rows and reports the
    ``object`` side; ``direction="backlinks"`` reads ``object=slug`` rows and
    reports the ``subject`` side. Each edge carries the ``predicate`` it was
    read under, so a caller can tell a ``links_to`` wikilink from a typed
    edge (``cites`` / ``supersedes`` / ``part_of``).

    ``predicates`` restricts the read to a known edge-type set; ``None``
    (the default) reads only ``links_to``, the wikilink predicate, so a
    typed edge never appears in an answer that asked for links. Passing the
    full :data:`PAGE_EDGE_PREDICATES` set reports every page edge type in
    one normalised list. Rows with a predicate outside the requested set are
    ignored, and a row whose endpoint is not a valid slug is dropped rather
    than guessed at.
    """
    if direction not in ("outbound", "backlinks"):
        raise ValueError("direction must be 'outbound' or 'backlinks'")
    allowed = tuple(predicates) if predicates is not None else (LINK_PREDICATE,)
    nearest = "object" if direction == "outbound" else "subject"
    far = "subject" if direction == "outbound" else "object"
    edges: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        predicate = row.get("predicate")
        if predicate not in allowed:
            continue
        near_slug = _canonical_or_none(row.get(nearest))
        far_slug = _canonical_or_none(row.get(far))
        if near_slug is None or far_slug is None:
            continue
        key = (near_slug, far_slug, str(predicate))
        if key in seen:
            continue
        seen.add(key)
        edges.append({nearest: near_slug, far: far_slug, "predicate": predicate})
    return edges


def typed_edge_targets(metadata: Mapping[str, Any] | None, *, predicate: str) -> list[str]:
    """Return the canonical target slugs a page's metadata records for ``predicate``.

    A typed edge is produced from page metadata, not ``[[wikilink]]``
    syntax: the metadata key is the edge predicate (``cites``, ``supersedes``,
    ``part_of``) and its value is a single slug or a list of slugs. Each
    entry is normalised to a page slug; an entry that is not a valid slug is
    dropped rather than guessed at, and the result is de-duplicated in
    metadata order. An unknown predicate or a missing key yields ``[]``.
    """
    if predicate not in TYPED_EDGE_PREDICATES:
        raise ValueError(f"predicate must be one of {TYPED_EDGE_PREDICATES}")
    if not isinstance(metadata, Mapping):
        return []
    raw = metadata.get(predicate)
    if raw is None:
        return []
    values: list[Any] = list(raw) if isinstance(raw, (list, tuple)) else [raw]
    seen: list[str] = []
    for value in values:
        slug = _canonical_or_none(value)
        if slug is None or slug in seen:
            continue
        seen.append(slug)
    return seen


def typed_edges_from_metadata(
    metadata: Mapping[str, Any] | None,
    *,
    subject: str,
) -> list[dict[str, Any]]:
    """Return the typed page edges one page's metadata records.

    Each entry is ``{"subject": <slug>, "predicate": <key>, "object": <target>}``
    in :data:`TYPED_EDGE_PREDICATES` order, de-duplicated. The subject is the
    page the metadata belongs to; the targets come from
    :func:`typed_edge_targets`. This is the metadata→triple projection the
    ingest path uses to produce typed edges; it never reads the page body,
    so a ``[[wikilink]]`` can only ever yield ``links_to``.
    """
    canonical = _canonical_or_none(subject)
    if canonical is None:
        raise ValueError("subject must be a valid page slug")
    edges: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for predicate in TYPED_EDGE_PREDICATES:
        for target in typed_edge_targets(metadata, predicate=predicate):
            key = (predicate, target)
            if key in seen:
                continue
            seen.add(key)
            edges.append({"subject": canonical, "predicate": predicate, "object": target})
    return edges


def _canonical_or_none(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return normalize_slug(value)
    except ValueError:
        return None


def select_citations(
    rows: Sequence[Mapping[str, Any]],
    *,
    query: str,
    limit: int = MAX_ANSWER_SOURCES,
) -> tuple[list[dict[str, Any]], float]:
    """Pick the page rows an answer may cite, and report how well it is grounded.

    Only rows that are page memories *and* expose a whole query token are
    eligible; candidates are ranked by how many tokens that exposed text
    covers. Terms are tokenised and reduced to the whole tokens of the
    citation text (slug, title, bounded summary), so a stop-word token never
    qualifies on its own and a term that is only a substring of a longer word
    is not counted — for example an unrelated citation containing "this" does
    not qualify for a question containing "is". Eligibility and ranking both
    read the citation itself and never the full body or metadata the citation
    does not carry, so a token that survives only beyond the summary boundary
    cannot make a citation that exposes no support look grounded. With no
    eligible citation the result is empty. The returned confidence is the
    share of query tokens the *returned* citations cover, measured over that
    same exposed text — never over a candidate the citation limit dropped. A
    one-token match on a five-token question is therefore reported as thin
    grounding rather than presented as a confident answer.
    """
    terms = _query_terms(query)
    if not terms:
        return [], 0.0
    scored: list[tuple[int, int, str, dict[str, Any]]] = []
    for index, row in enumerate(rows):
        if not is_letter(row):
            continue
        slug = page_slug(row)
        if slug is None:
            continue
        citation = article_summary(row)
        # Eligibility is decided on the citation the caller will receive, not
        # on the full body or on metadata the citation does not carry: a token
        # that survives only beyond the summary boundary would otherwise
        # qualify a citation whose exposed text never supports the query.
        tokens = _citation_tokens(slug, citation)
        hits = [term for term in terms if term in tokens]
        if not hits:
            continue
        scored.append((-len(hits), index, slug, citation))
    scored.sort(key=lambda item: (item[0], item[1]))
    chosen = scored[:limit]
    citations = [item[3] for item in chosen]
    exposed: set[str] = set()
    for item in chosen:
        exposed |= _citation_tokens(item[2], item[3])
    covered = {term for term in terms if term in exposed}
    confidence = len(covered) / len(terms)
    return citations, round(confidence, 4)


def _citation_tokens(slug: str, citation: Mapping[str, Any]) -> frozenset[str]:
    """Return the whole tokens one citation exposes to the caller.

    Stop words are dropped: a citation that only carries a stop word shared
    with the query must not qualify, because a stop word is not evidence that
    the page covers the question.
    """
    parts = [slug]
    for key in ("title", "summary"):
        value = citation.get(key)
        if isinstance(value, str):
            parts.append(value)
    return frozenset(
        token
        for token in _tokenize(" ".join(parts))
        if len(token) >= 2 and token not in STOP_WORDS
    )


_TERM_SPLIT = re.compile(r"[^0-9a-z]+")

#: Words that carry no grounding evidence on their own.
#:
#: One policy serves every tokeniser: the question terms a verb searches with
#: and the citation tokens an answer is scored against (:func:`query_terms` and
#: :func:`_citation_tokens`) both drop exactly this set, so a word can never
#: ground a citation on one path while being ignored on the other. Without the
#: short function words below, a question such as "is it a plan" would match
#: any page containing "is", and an unrelated citation would look grounded.
STOP_WORDS = frozenset(
    {
        "a", "about", "after", "also", "am", "an", "and", "any", "are",
        "as", "at", "be", "been", "but", "by", "can", "do", "does", "for",
        "from", "had", "has", "have", "he", "her", "his", "how", "i", "if",
        "in", "into", "is", "it", "its", "just", "me", "my", "no", "not",
        "of", "on", "or", "our", "out", "she", "should", "so", "than", "that",
        "the", "their", "them", "then", "there", "these", "they", "this",
        "to", "up", "us", "was", "we", "were", "what", "when", "where",
        "which", "who", "why", "will", "with", "would", "you", "your",
    }
)

#: Pre-rename alias kept so an existing import keeps resolving.
_STOP_WORDS = STOP_WORDS


def _tokenize(text: str) -> list[str]:
    """Split text into lower-case alphanumeric tokens."""
    return [token for token in _TERM_SPLIT.split(text.lower()) if token]


def query_terms(query: str) -> list[str]:
    """Return the query's content tokens, deduplicated, stop words dropped.

    A query is prose (``what does onboarding say about access?``); the terms
    that can ground a citation are its content tokens. With no content token
    there is nothing to ground — stop words alone are not evidence that a
    page answers the question — and the citation selection is empty.

    This is the single tokeniser policy for a query: the MCP verbs search
    with it and the citation scorer (:func:`select_citations`) scores with
    it, so both drop the same :data:`STOP_WORDS` and the same one-character
    tokens.
    """
    terms: list[str] = []
    for token in _tokenize(query or ""):
        if len(token) < 2 or token in STOP_WORDS or token in terms:
            continue
        terms.append(token)
    return terms


#: Pre-rename alias kept so an existing import keeps resolving.
_query_terms = query_terms


__all__ = [
    "LINK_PREDICATE",
    "MAX_ANSWER_SOURCES",
    "MAX_ARTICLES_PER_READ",
    "PAGE_EDGE_PREDICATES",
    "SOURCE_REF_KEY",
    "SOURCE_TYPE_KEY",
    "STOP_WORDS",
    "TITLE_KEY",
    "TYPED_EDGE_META_KEYS",
    "TYPED_EDGE_PREDICATES",
    "article_metadata_filter",
    "article_summary",
    "bound_source_type",
    "extract_wikilinks",
    "link_triples",
    "page_slug",
    "query_terms",
    "select_citations",
    "typed_edge_targets",
    "typed_edges_from_metadata",
]
