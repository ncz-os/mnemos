"""PINAKES — letters (wiki articles) stored as namespace-scoped memories.

PINAKES keeps a Markdown corpus in MNEMOS as an index: one page becomes one
memory inside a per-corpus namespace, keyed by a stable slug, with the page's
``[[wikilinks]]`` held as knowledge-graph triples. This module owns the small,
transport-neutral pieces of that contract that both the REST layer and the MCP
tool surface need:

* :func:`normalize_slug` — the canonical slug shape used as the article key.
* :func:`letter_metadata_filter` — the exact-match metadata filter that
  identifies a page memory inside a namespace. Every page memory carries
  ``page_type = "letter"`` and ``slug = <slug>``, so a lookup is scoped by
  namespace *and* slug rather than by slug alone. Two corpora may therefore
  hold identically named pages without colliding.
* :func:`is_letter` — a reader-side check for a returned memory row.
* :mod:`mnemos.domain.pinakes.query` — the wiki-verb query shapes (page
  filters, wikilink extraction, edge direction, citation selection) added
  with the P2 verb set.

Nothing here reaches for a persistence driver: corpus content lives in the
memory store, and callers go through the existing memory read paths
(``GET /v1/memories?namespace=..&meta=..``) rather than a new store.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

#: Metadata key naming the index that owns a memory row.
PAGE_TYPE_KEY = "page_type"

#: Value of :data:`PAGE_TYPE_KEY` for a PINAKES page memory.
PAGE_TYPE_LETTER = "letter"

#: Metadata key carrying the stable slug of a page memory.
SLUG_KEY = "slug"

#: Maximum slug length accepted by :func:`normalize_slug`.
MAX_SLUG_LENGTH = 200

# Slugs are lowercase, dot/dash/underscore separated path-ish tokens with
# optional ``/`` grouping (``guides/onboarding``). ``..`` cannot match because
# every segment has to start with an alphanumeric character.
_SLUG_PATTERN = re.compile(r"\A[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?(?:/[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?)*\Z")


def normalize_slug(value: object) -> str:
    """Return the canonical form of an article slug.

    Surrounding whitespace is trimmed and the remainder must match the slug
    grammar (see :data:`_SLUG_PATTERN`). Anything else raises ``ValueError``
    so callers fail before issuing a read rather than silently matching no
    row.
    """
    if not isinstance(value, str):
        raise ValueError(f"slug must be a string, got {type(value).__name__}")
    slug = value.strip()
    if not slug:
        raise ValueError("slug must be non-empty")
    if len(slug) > MAX_SLUG_LENGTH:
        raise ValueError(f"slug must be at most {MAX_SLUG_LENGTH} characters")
    if not _SLUG_PATTERN.match(slug):
        raise ValueError(
            "slug must be lowercase alphanumeric segments separated by "
            "'-', '_', '.' or '/'"
        )
    return slug


def letter_metadata_filter(slug: object) -> dict[str, str]:
    """Exact-match metadata filter selecting the page memory for ``slug``.

    The result is the pair list consumed by ``?meta=key:value`` on
    ``GET /v1/memories``. Namespace scoping is a separate filter: a slug is
    unique only within one corpus namespace.
    """
    return {PAGE_TYPE_KEY: PAGE_TYPE_LETTER, SLUG_KEY: normalize_slug(slug)}


def is_letter(row: Any) -> bool:
    """Return True when a returned memory row is a PINAKES page memory."""
    metadata = row.get("metadata") if isinstance(row, Mapping) else None
    if not isinstance(metadata, Mapping):
        return False
    return metadata.get(PAGE_TYPE_KEY) == PAGE_TYPE_LETTER


__all__ = [
    "MAX_SLUG_LENGTH",
    "PAGE_TYPE_KEY",
    "PAGE_TYPE_LETTER",
    "SLUG_KEY",
    "is_letter",
    "letter_metadata_filter",
    "normalize_slug",
]

# The wiki-verb query shapes are imported last so the submodule can use the
# constants and helpers above without a partially initialised import cycle.
from . import query  # noqa: E402  (re-exported for callers)

__all__ += ["query"]
