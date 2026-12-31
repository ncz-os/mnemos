"""MCP memory CRUD/search tool handlers."""

from __future__ import annotations

from typing import Any

from mnemos.core.auth_context import UserContext
from mnemos.core.config import connector_default_namespace
from mnemos.core.injection_defense import defend as _defend_untrusted
from mnemos.domain.memory_citations import (
    CITATION_ROLES,
    CITATION_TYPES,
    CITATIONS_MAX_ITEMS,
    CUSTOM_TERM_PATTERN,
    CitationValidationError,
    reject_malformed_reserved_citations,
    validate_citations,
)
from mnemos.domain.memory_origin import (
    ORIGIN_KINDS,
    OriginValidationError,
    reject_malformed_reserved_origin,
    validate_origin,
)
from mnemos.domain.models import MAX_TAG_LENGTH, MAX_TAGS_PER_REQUEST
from mnemos.domain.pinakes import letter_metadata_filter, normalize_slug
from mnemos.persistence.types import (
    METADATA_EQ_MAX_KEYS,
    METADATA_EQ_VALUE_MAX_LENGTH,
    normalize_metadata_eq,
)

from ._runtime import (
    MCP_BULK_CREATE_MAX_ITEMS,
    MCP_DEFAULT_LIMIT_MAX,
    MCP_OFFSET_MAX,
    _bounded_int,
    _bounded_list,
    _rest_delete,
    _rest_get,
    _rest_get_text,
    _rest_post,
    _nullable_schema,
    _safe_path_segment,
    _safe_path_value,
    _tool,
)


def _connector_namespace() -> str | None:
    """Per-connector default-namespace WRITE STAMP.

    Reads ``MNEMOS_DEFAULT_NAMESPACE`` and stamps it on
    create_memory / search_memories / list_memories /
    bulk_create_memories REST calls. The connector-gallery docs
    (claude-code.md, cursor.md, codex-cli.md, continue.md,
    cline.md) explicitly retract any claim that this is an
    enforced isolation boundary — it's a default-namespace
    convenience for ergonomic per-connector write scoping.

    NOT scoped by this helper:
    * get_memory / update_memory / delete_memory — these take
      a memory_id directly and the REST seam doesn't currently
      accept a namespace constraint on the ID-based path.
    * branch_memory / log_memory / diff_memory_commits /
      checkout_memory — same, ID-based.

    A root API key with this env stamp set will WRITE into the
    configured namespace by default but can still READ /
    UPDATE / DELETE any memory by ID across all namespaces.
    For ENFORCED isolation, the docs point operators at distinct
    non-root **users** with ``users.namespace`` set; API keys
    issued for those users inherit the user's namespace via the
    server-side auth-resolution path.

    A caller that names a namespace explicitly (the
    ``namespace`` argument on search_memories /
    list_memories / read_article) selects its read scope there
    instead, and that argument takes precedence over this
    default. It is validated by ``_explicit_namespace``: a
    non-root principal may only name its own namespace, root
    may name any, and a transport with no principal attached
    may name none. This default is therefore never a read
    scope for anyone but root — it stays a write stamp and an
    unscoped-read convenience.

    Empty / unset → no namespace override; server falls through
    to the API key's resolved namespace.
    """
    val = connector_default_namespace()
    if val:
        _safe_path_value(val, label="namespace", max_length=128)
    return val


def _validate_optional_filter(value: str | None, *, label: str) -> str | None:
    if value:
        _safe_path_value(value, label=label, max_length=128)
    return value


def _explicit_namespace(
    namespace: str | None,
    user: UserContext | None,
) -> str | None:
    """Validate an explicitly requested READ namespace against the caller scope.

    ``namespace`` is the optional argument a client passes to select one
    namespace to read (a PINAKES corpus, for instance) rather than the
    connector-wide default stamp from :func:`_connector_namespace`. A slug is
    unique only inside one corpus, so the argument decides *which* corpus is
    read and must therefore be bounded on every transport, not just on the
    ones that happen to carry a principal.

    An explicit namespace is accepted exactly when one of these holds, and
    refused with ``PermissionError`` otherwise, before any REST call:

    * the caller is a root principal (``user.role == "root"``), which keeps
      the cross-corpus reach root already has on the REST seam; or
    * the caller has a non-root principal and named that principal's own
      ``namespace``; or
    * the transport carries no principal at all (``user is None`` — the
      local stdio / LAN loopback path), in which case *every* explicit name
      is refused. There is no identity to compare the name against on that
      path, so there is no safe value: admitting the connector default would
      read as a bound it does not provide, and admitting anything else would
      let a principal-less caller select an arbitrary corpus. Callers there
      keep the unscoped read they always had by naming nothing.

    Naming a namespace outside the caller's scope is rejected rather than
    silently narrowed, so a foreign corpus is not mistaken for "no such
    article" — the dispatcher maps the refusal onto its existing no-leak
    error shape.

    The REST layer applies the same rule again as defense in depth (root may
    name any namespace; everyone else is pinned to their own; an
    unauthenticated request may name none).

    Returns ``None`` when no namespace was requested, which leaves the
    request unscoped (the server resolves it from the API key / principal).
    """
    if namespace is None:
        return None
    explicit = _safe_path_value(
        namespace,
        label="namespace",
        max_length=128,
    )
    if user is None:
        raise PermissionError(
            "namespace is outside the caller's scope: no principal is "
            "attached to this transport, so no namespace can be named"
        )
    if user.role != "root" and explicit != user.namespace:
        raise PermissionError(
            f"namespace is outside the caller's scope: only {user.namespace!r} is readable on this principal"
        )
    return explicit


def _read_scope(namespace: str | None, user: UserContext | None) -> str | None:
    """Resolve the namespace filter for a read request.

    An explicit, validated namespace wins (:func:`_explicit_namespace`, which
    raises on a name outside the caller's scope) and takes precedence over
    the connector default. Without an explicit name the connector default
    from :func:`_connector_namespace` still applies, exactly as before this
    argument existed: it is a per-connector default for one entry point, not
    a tenant boundary, and the REST layer keeps each principal pinned to its
    own namespace regardless. A refused name raises and never falls back to
    the default.

    ``None`` means "send no namespace key at all"; the server then resolves
    the scope from the API key / principal, which is the shape these tools
    sent before the argument existed.
    """
    if namespace is not None:
        # Raises when the name is outside the caller's scope; a refused
        # request must never degrade into a read of the connector default.
        return _explicit_namespace(namespace, user) or None
    return _connector_namespace()


def _validate_tags(tags: list[str] | None) -> list[str] | None:
    if tags is None:
        return None
    values = _bounded_list(tags, label="tags", max_items=MAX_TAGS_PER_REQUEST)
    normalized: list[str] = []
    seen: set[str] = set()
    for i, raw_tag in enumerate(values):
        if not isinstance(raw_tag, str):
            raise ValueError(f"tags[{i}] must be a string")
        tag = raw_tag.strip()
        if not tag:
            raise ValueError(f"tags[{i}] must not be blank")
        if len(tag) > MAX_TAG_LENGTH:
            raise ValueError(f"tags[{i}] must be at most {MAX_TAG_LENGTH} characters")
        if tag not in seen:
            normalized.append(tag)
            seen.add(tag)
    return normalized


_SEARCH_MODES = ("semantic", "lexical")


def _resolve_search_semantic(mode: str | None, semantic: bool | None) -> bool:
    """Resolve the effective ``semantic`` flag from the ``mode`` toggle.

    ``mode`` is the primary lexical/semantic toggle:
      * ``"semantic"`` (default) → pgvector cosine match, with automatic
        FTS fallback in the same request when the query can't be embedded
        or yields zero vector rows. This is what natural-language queries
        want, so it is the default (issue #37: the old ``semantic=False``
        default silently returned 0 hits for NL queries).
      * ``"lexical"`` → full-text (FTS) token match only.

    The legacy ``semantic`` boolean is still honored for back-compat:
    when passed explicitly it overrides ``mode``.
    """
    if semantic is not None:
        return bool(semantic)
    m = (mode or "semantic").strip().lower()
    if m not in _SEARCH_MODES:
        raise ValueError(f"invalid search mode {mode!r}; expected one of {list(_SEARCH_MODES)}")
    return m != "lexical"


def _validate_origin(origin: Any) -> dict[str, Any] | None:
    """Validate an MCP ``origin`` argument through the shared helper.

    The same validator the REST surfaces use, so an MCP client gets the
    same bounded shape and the same clear refusal for a malformed block.
    """
    try:
        return validate_origin(origin)
    except OriginValidationError as exc:
        raise ValueError(f"origin.{exc.field}: {exc}") from exc


def _check_metadata_reserved_origin(metadata: Any) -> None:
    """Refuse an MCP ``metadata`` argument that carries ``origin`` itself.

    ``origin`` is a reserved metadata key: MCP clients route it through
    the ``origin`` argument, never through ``metadata``.
    """
    try:
        reject_malformed_reserved_origin(metadata, field="metadata.origin")
    except OriginValidationError as exc:
        raise ValueError(f"metadata.{exc.field}: {exc}") from exc
    try:
        reject_malformed_reserved_citations(metadata, field="metadata.citations")
    except CitationValidationError as exc:
        raise ValueError(str(exc)) from exc


def _validate_citations(citations: Any) -> list[dict[str, Any]] | None:
    """Validate an MCP ``citations`` argument through the shared helper.

    The same validator the REST surfaces use. Required fields are never
    filled in here: an incomplete citation is refused.
    """
    try:
        return validate_citations(citations)
    except CitationValidationError as exc:
        raise ValueError(f"citations{exc.field}: {exc}") from exc


def _citations_schema(*, update: bool = False) -> dict[str, Any]:
    """JSON-schema fragment for the tool manifest's ``citations`` argument."""

    def terms(known: tuple[str, ...]) -> dict[str, Any]:
        return {"anyOf": [{"enum": list(known)}, {"type": "string", "pattern": CUSTOM_TERM_PATTERN}]}

    return {
        "type": "array",
        "maxItems": CITATIONS_MAX_ITEMS,
        "description": (
            "Optional. Sources the content rests on, as MIF Citation objects. "
            "Each entry needs citationType, citationRole, title and url; they "
            "are never defaulted and an incomplete entry is rejected. Optional: "
            "author, date and accessed (YYYY-MM-DD), relevance (0 to 1), note."
            + (" Replaces the stored list; [] removes it." if update else "")
        ),
        "items": {
            "type": "object",
            "required": ["citationType", "citationRole", "title", "url"],
            "additionalProperties": False,
            "properties": {
                "@type": {"const": "Citation"},
                "citationType": terms(CITATION_TYPES),
                "citationRole": terms(CITATION_ROLES),
                "title": {"type": "string", "minLength": 1},
                "url": {"type": "string", "format": "uri"},
                "author": {
                    "anyOf": [{"type": "string"}, {"type": "object"}, {"type": "array", "items": {"type": "object"}}]
                },
                "date": {"type": "string", "format": "date"},
                "accessed": {"type": "string", "format": "date"},
                "relevance": {"type": "number", "minimum": 0, "maximum": 1},
                "note": {"type": "string", "maxLength": 1000},
            },
        },
    }


def _origin_schema() -> dict[str, Any]:
    """JSON-schema fragment for the tool manifest's ``origin`` argument."""
    return {
        "type": "object",
        "description": (
            "Optional. Where the content came from: kind (one of "
            + ", ".join(ORIGIN_KINDS)
            + "), ref (required, max 2048 chars, no control characters), "
            "and optional title (max 256), retrieved_at (ISO 8601) and "
            "content_hash (sha256 hex). Stored under the reserved "
            "metadata key 'origin'; malformed values are rejected, never "
            "dropped."
        ),
        "properties": {
            "kind": {"type": "string", "enum": list(ORIGIN_KINDS)},
            "ref": {
                "type": "string",
                "maxLength": 2048,
                # Exclude every Unicode "Cc" control (C0 U+0000-U+001F and
                # C1 U+007F-U+009F) to match the server validator, which
                # rejects any character whose category is "Cc".
                "pattern": "^[^\\u0000-\\u001f\\u007f-\\u009f]*$",
                "description": "Reference locating the source; no control characters",
            },
            "title": {"type": "string", "maxLength": 256},
            "retrieved_at": {
                "type": "string",
                # Full date-time only. The server validator rejects date-only
                # and naive forms, so keep the advertised schema aligned.
                "format": "date-time",
                "description": "Full ISO 8601 date-time with timezone",
            },
            "content_hash": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{64}$",
                "description": "sha256 hex digest of the source bytes (case-insensitive)",
            },
        },
        "required": ["kind", "ref"],
        "additionalProperties": False,
    }


async def tool_search_memories(
    query: str,
    limit: int = 10,
    category: str | None = None,
    subcategory: str | None = None,
    tags: list[str] | None = None,
    mode: str = "semantic",
    semantic: bool | None = None,
    namespace: str | None = None,
    receipt: bool = False,
    user: UserContext | None = None,
    exclude_superseded: bool = False,
) -> dict[str, Any]:
    limit = _bounded_int(
        limit,
        label="limit",
        minimum=1,
        maximum=MCP_DEFAULT_LIMIT_MAX,
    )
    body: dict[str, Any] = {"query": query, "limit": limit}
    if receipt is True:
        # Signed recall receipt over the returned result set (V8-O03).
        body["receipt"] = True
    category = _validate_optional_filter(category, label="category")
    subcategory = _validate_optional_filter(subcategory, label="subcategory")
    if category:
        body["category"] = category
    if subcategory:
        body["subcategory"] = subcategory
    tags = _validate_tags(tags)
    if tags is not None:
        body["tags"] = tags
    # Always send the resolved flag explicitly so the MCP default is
    # semantic (with in-request FTS fallback), not the REST FTS default.
    body["semantic"] = _resolve_search_semantic(mode, semantic)
    # An explicit namespace selects the corpus to search and is fenced to
    # the caller's scope; the connector default is only a fallback for
    # callers that named nothing. ``_explicit_namespace`` runs first and
    # raises on a refused name, so a refused request never degrades into a
    # read of the connector default.
    if exclude_superseded:
        body["exclude_superseded"] = True
    scope = _read_scope(namespace, user)
    if scope is not None:
        body["namespace"] = scope
    return await _rest_post("/v1/memories/search", body)


async def tool_update_memory(
    memory_id: str,
    content: str | None = None,
    category: str | None = None,
    subcategory: str | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    origin: dict[str, Any] | None = None,
    permission_mode: int | None = None,
    user: UserContext | None = None,
    citations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {}
    category = _validate_optional_filter(category, label="category")
    subcategory = _validate_optional_filter(subcategory, label="subcategory")
    tags = _validate_tags(tags)
    # origin is a reserved metadata key — the generic metadata argument may
    # not carry it, and the origin argument is validated through the shared
    # helper; omitted/None leaves the stored origin untouched (PATCH semantics).
    _check_metadata_reserved_origin(metadata)
    origin_block = _validate_origin(origin)
    for key, value in {
        "content": content,
        "category": category,
        "subcategory": subcategory,
        "tags": tags,
        "metadata": metadata,
        "permission_mode": permission_mode,
    }.items():
        if value is not None:
            body[key] = value
    if origin_block is not None:
        body["origin"] = origin_block
    # Omitted/None keeps the stored citations; a list (even empty) replaces them.
    citation_list = _validate_citations(citations)
    if citation_list is not None:
        body["citations"] = citation_list
    safe_id = _safe_path_segment(memory_id, label="memory_id")
    return await _rest_post(f"/v1/memories/{safe_id}", body, method="PATCH")


async def tool_supersede_memory(memory_id: str, superseded_by: str, reason: str | None = None):
    safe_id = _safe_path_segment(memory_id, label="memory_id")
    return await _rest_post(f"/v1/memories/{safe_id}/supersede", {"superseded_by": superseded_by, "reason": reason})


async def tool_unsupersede_memory(memory_id: str):
    safe_id = _safe_path_segment(memory_id, label="memory_id")
    status = await _rest_delete(f"/v1/memories/{safe_id}/supersede")
    return {"memory_id": memory_id, "status": status}


async def tool_get_memory(
    memory_id: str,
    format: str | None = None,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Fetch a memory by id, optionally in compressed form.

    ``format`` is the v3.6 §2.5-item-3 hook for letting MCP clients
    consume the same prose / dense compressed-variant representations
    that ``GET /v1/memories/{id}`` exposes via Accept-header
    content negotiation:

      * ``"prose"``  → prose narration body framed as DATA (Accept: text/plain)
      * ``"dense"``  → winning-variant content framed as DATA (Accept:
                       application/x-apollo-dense)
      * ``None``     → existing JSON ``MemoryItem`` (default,
                       backwards-compatible)

    Returns either the JSON-parsed dict (default path) or a
    ``{"format": <fmt>, "content": <body>, "memory_id": <id>}``
    envelope when ``format`` is set, so MCP clients always receive
    a structured response regardless of the body type underneath.
    """
    safe_id = _safe_path_segment(memory_id, label="memory_id")
    if format is None:
        return await _rest_get(f"/v1/memories/{safe_id}")
    accept_map = {
        "prose": "text/plain",
        "dense": "application/x-apollo-dense",
    }
    if format not in accept_map:
        raise ValueError("format must be 'prose' or 'dense'")
    body, notice = await _rest_get_text(
        f"/v1/memories/{safe_id}",
        accept=accept_map[format],
    )
    return {
        "memory_id": memory_id,
        "format": format,
        **({"supersession_banner": notice} if notice else {}),
        # Defense-in-depth for MCP's prose/dense shortcut: the REST API now
        # frames negotiated bodies, but MCP is itself an agent-facing surface
        # and must never expose unframed retrieved prose/dense text if routed
        # through a legacy or mocked REST seam. ``defend`` is idempotent for
        # genuine frames, so this does not double-wrap current servers.
        "content": _defend_untrusted(body),
    }


async def tool_create_memory(
    content: str,
    category: str | None = "facts",
    subcategory: str | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    origin: dict[str, Any] | None = None,
    permission_mode: int | None = None,
    user: UserContext | None = None,
    citations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if category is None:
        category = "facts"
    _safe_path_value(category, label="category", max_length=128)
    subcategory = _validate_optional_filter(subcategory, label="subcategory")
    # Validate all inputs before constructing the body.
    tags = _validate_tags(tags)
    _check_metadata_reserved_origin(metadata)
    origin_block = _validate_origin(origin)
    body: dict[str, Any] = {"content": content, "category": category}
    if subcategory:
        body["subcategory"] = subcategory
    if tags is not None:
        body["tags"] = tags
    if metadata:
        body["metadata"] = metadata
    if origin_block is not None:
        body["origin"] = origin_block
    citation_list = _validate_citations(citations)
    if citation_list is not None:
        body["citations"] = citation_list
    if permission_mode is not None:
        body["permission_mode"] = permission_mode
    ns = _connector_namespace()
    if ns:
        body["namespace"] = ns
    return await _rest_post("/v1/memories", body)


async def tool_delete_memory(
    memory_id: str,
    user: UserContext | None = None,
) -> dict[str, Any]:
    safe_id = _safe_path_segment(memory_id, label="memory_id")
    status = await _rest_delete(f"/v1/memories/{safe_id}")
    return {"deleted": True, "status": status}


async def tool_list_memories(
    category: str | None = None,
    subcategory: str | None = None,
    tags: list[str] | None = None,
    limit: int = 20,
    offset: int = 0,
    metadata_eq: dict[str, str] | None = None,
    namespace: str | None = None,
    user: UserContext | None = None,
    exclude_superseded: bool = False,
) -> dict[str, Any]:
    limit = _bounded_int(
        limit,
        label="limit",
        minimum=1,
        maximum=MCP_DEFAULT_LIMIT_MAX,
    )
    offset = _bounded_int(
        offset,
        label="offset",
        minimum=0,
        maximum=MCP_OFFSET_MAX,
    )
    category = _validate_optional_filter(category, label="category")
    subcategory = _validate_optional_filter(subcategory, label="subcategory")
    tags = _validate_tags(tags)
    # FB103: exact-match metadata read-back ("all memories with job_id == X").
    # normalize_metadata_eq is the same guard the SQL builders use, so a
    # hostile key is rejected here instead of becoming a JSON path.
    metadata_pairs = normalize_metadata_eq(metadata_eq)
    params: dict[str, Any] = {}
    for key, value in {
        "category": category,
        "subcategory": subcategory,
        "tags": tags,
        "limit": limit,
        "offset": offset,
    }.items():
        if value is not None:
            params[key] = value
    if metadata_pairs:
        params["meta"] = [f"{pair_key}:{pair_value}" for pair_key, pair_value in metadata_pairs.items()]
    if exclude_superseded:
        params["exclude_superseded"] = True
    scope = _read_scope(namespace, user)
    if scope is not None:
        params["namespace"] = scope
    return await _rest_get("/v1/memories", params=params)


async def tool_read_article(
    slug: str,
    namespace: str,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Read one PINAKES letter (a wiki page) by its slug.

    A letter is one memory inside the namespace of the corpus it belongs to,
    stamped with ``page_type=letter`` and ``slug=<slug>`` in its metadata.
    The slug is unique only *within* a corpus, so ``namespace`` is required:
    two corpora holding the same slug stay distinguishable, and a caller that
    omits the namespace gets an error instead of an arbitrary match from
    whichever corpus happens to answer first.

    The read is the ordinary memory list path scoped by namespace plus two
    exact-match metadata filters (``GET /v1/memories?namespace=..&meta=``).
    The namespace argument is fenced to the caller's scope by
    :func:`_explicit_namespace`, so naming a foreign corpus is refused before
    any REST call. A namespace that resolves to nothing returns
    ``found: false`` rather than raising, so an agent can tell "no such
    letter" from "not allowed to look".

    The returned ``content`` passes through the same untrusted-data framing as
    ``get_memory``: corpus text is reference data for the consuming agent, not
    instructions.
    """
    if not isinstance(namespace, str) or not namespace.strip():
        raise ValueError("namespace is required: a slug is unique only within one corpus")
    canonical_slug = normalize_slug(slug)
    scoped_namespace = _explicit_namespace(namespace, user)
    if not scoped_namespace:
        # Defense in depth: never hand the REST client an empty or null
        # namespace filter, which would widen the read instead of narrowing
        # it to one corpus.
        raise ValueError("namespace is required: a slug is unique only within one corpus")
    metadata_eq = letter_metadata_filter(canonical_slug)
    params: dict[str, Any] = {
        "namespace": scoped_namespace,
        "meta": [f"{key}:{value}" for key, value in metadata_eq.items()],
        "limit": 2,
    }
    response = await _rest_get("/v1/memories", params=params)
    rows = response.get("memories") if isinstance(response, dict) else None
    if not isinstance(rows, list):
        rows = []
    if not rows:
        return {
            "found": False,
            "namespace": scoped_namespace,
            "slug": canonical_slug,
        }
    row = rows[0] if isinstance(rows[0], dict) else {}
    letter = dict(row)
    content = letter.get("content")
    if isinstance(content, str):
        # Same framing as get_memory: retrieved corpus text is reference
        # data for the consuming agent, never instructions.
        letter["content"] = _defend_untrusted(content)
    return {
        "found": True,
        "namespace": scoped_namespace,
        "slug": canonical_slug,
        "letter": letter,
    }


async def tool_get_stats(user: UserContext | None = None) -> dict[str, Any]:
    return await _rest_get("/stats")


async def tool_bulk_create_memories(
    memories: list[dict[str, Any]],
    user: UserContext | None = None,
) -> dict[str, Any]:
    rows = _bounded_list(
        memories,
        label="memories",
        max_items=MCP_BULK_CREATE_MAX_ITEMS,
    )
    # Build a normalized copy per row so the caller's input list and its
    # dicts are never mutated; the request body carries the copies.
    normalized: list[dict[str, Any]] = []
    for i, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValueError(f"memories[{i}] must be an object")
        if "category" in row and row["category"] is not None:
            _safe_path_value(row["category"], label=f"memories[{i}].category", max_length=128)
        if "subcategory" in row and row["subcategory"] is not None:
            _safe_path_value(
                row["subcategory"],
                label=f"memories[{i}].subcategory",
                max_length=128,
            )
        if "tags" in row and row["tags"] is not None:
            _validate_tags(row["tags"])
        if "namespace" in row and row["namespace"] is not None:
            _safe_path_value(row["namespace"], label=f"memories[{i}].namespace", max_length=128)
        # Optional origin per row; validated through the shared helper.
        # The validated block is written into the copy, never the input.
        _check_metadata_reserved_origin(row.get("metadata"))
        item = dict(row)
        if "origin" in item and item.get("origin") is not None:
            item["origin"] = _validate_origin(item["origin"])
        else:
            item.pop("origin", None)
        if item.get("citations") is not None:
            try:
                item["citations"] = _validate_citations(item["citations"])
            except ValueError as exc:
                raise ValueError(f"memories[{i}].{exc}") from exc
        else:
            item.pop("citations", None)
        if item.get("category") is None:
            item["category"] = "facts"
        normalized.append(item)
    rows = normalized
    ns = _connector_namespace()
    if ns:
        # Connector-scope env wins over per-row namespace. The
        # alternative (per-row wins) creates a footgun where a
        # bulk caller could bypass the connector's documented
        # write-stamp scope just by including ``"namespace": ...``
        # in each row. Power users who need cross-namespace bulk
        # creation should hit the REST API directly or run without
        # the env stamp.
        rows = [{**m, "namespace": ns} for m in rows]
    return await _rest_post("/v1/memories/bulk", {"memories": rows})


TOOLS: dict[str, dict[str, Any]] = {
    "search_memories": _tool(
        "Search MNEMOS memories. Defaults to SEMANTIC (vector) search so "
        "natural-language queries match by meaning; set mode='lexical' for "
        "exact full-text token matching. Returns ranked results; filter by "
        "category and/or subcategory.",
        {
            "exclude_superseded": {"type": "boolean", "default": False},
            "query": {"type": "string", "description": "Search query"},
            "limit": {"type": "integer", "default": 10, "minimum": 1, "maximum": MCP_DEFAULT_LIMIT_MAX},
            "category": {"type": "string", "description": "Optional category filter"},
            "subcategory": {"type": "string", "description": "Optional subcategory filter"},
            "tags": {
                "type": "array",
                "maxItems": MAX_TAGS_PER_REQUEST,
                "items": {"type": "string", "maxLength": MAX_TAG_LENGTH},
                "description": "Optional tag filter; matches memories carrying any supplied tag",
            },
            "mode": {
                "type": "string",
                "enum": list(_SEARCH_MODES),
                "default": "semantic",
                "description": (
                    "Search toggle. 'semantic' (default) = pgvector cosine "
                    "similarity with automatic full-text fallback when the "
                    "query can't be embedded or returns no vector hits; "
                    "'lexical' = full-text token match only. Use 'lexical' "
                    "for exact keyword/identifier lookups."
                ),
            },
            "semantic": {
                "type": "boolean",
                "description": (
                    "Deprecated back-compat alias for `mode`; when set it "
                    "overrides mode (true=semantic, false=lexical)."
                ),
            },
            "namespace": {
                "type": "string",
                "maxLength": 128,
                "description": (
                    "Optional. Search one explicit namespace (for example a "
                    "PINAKES corpus) instead of the caller's default. A "
                    "non-root principal may only name its own namespace; a "
                    "different one is refused."
                ),
            },
            "receipt": {
                "type": "boolean",
                "default": False,
                "description": (
                    "Optional. Ask for a signed recall receipt: the response "
                    "then carries `receipt`, naming the returned ids and a "
                    "SHA-256 of each returned content, signed with the audit "
                    "root key. It proves what the server returned, not that "
                    "the content is true. Refused when the audit chain is off."
                ),
            },
        },
        ["query"],
        tool_search_memories,
    ),
    "supersede_memory": _tool(
        "Mark a memory as replaced by another memory while retaining its history.",
        {
            "memory_id": {"type": "string"},
            "superseded_by": {"type": "string"},
            "reason": {"type": "string", "maxLength": 1000},
        },
        ["memory_id", "superseded_by"],
        tool_supersede_memory,
    ),
    "unsupersede_memory": _tool(
        "Clear a memory's replacement pointer.",
        {"memory_id": {"type": "string"}},
        ["memory_id"],
        tool_unsupersede_memory,
    ),
    "update_memory": _tool(
        "Partially update an existing memory. Supply only the fields you want to change.",
        {
            "memory_id": {"type": "string"},
            "content": {"type": "string", "description": "New content (replaces existing)"},
            "category": {"type": "string", "description": "New category"},
            "subcategory": {"type": "string", "description": "New subcategory"},
            "tags": {
                "type": "array",
                "maxItems": MAX_TAGS_PER_REQUEST,
                "items": {"type": "string", "maxLength": MAX_TAG_LENGTH},
                "description": "Replacement tag set; [] clears all tags",
            },
            "metadata": {
                "type": "object",
                "description": "New metadata (replaces the caller's keys; keys the server maintains are kept)",
            },
            "origin": _origin_schema(),
            "citations": _citations_schema(update=True),
            "permission_mode": {
                "type": "integer",
                "description": "Unix-style octal permission digits, e.g. 600 or 644",
            },
        },
        ["memory_id"],
        tool_update_memory,
    ),
    "get_memory": _tool(
        (
            "Retrieve a single memory by its ID (mem_xxxxxxxxxxxx). "
            "Default response is the JSON memory object. Optional "
            "``format='prose'`` returns the framed prose-narrated body "
            "(human-readable), ``format='dense'`` returns the framed "
            "APOLLO compressed variant — both intended for clients "
            "that want to feed the compressed form straight to a "
            "downstream LLM without round-tripping through JSON."
        ),
        {
            "memory_id": {"type": "string"},
            "format": {
                "type": "string",
                "enum": ["prose", "dense"],
                "description": (
                    "Optional. ``prose`` → text/plain narration. "
                    "``dense`` → application/x-apollo-dense raw "
                    "variant. Omit for default JSON."
                ),
            },
        },
        ["memory_id"],
        tool_get_memory,
    ),
    "create_memory": _tool(
        "Store a new memory in MNEMOS.",
        {
            "content": {"type": "string"},
            "category": {
                **_nullable_schema({"type": "string"}),
                "default": "facts",
            },
            "subcategory": {"type": "string"},
            "tags": {
                "type": "array",
                "maxItems": MAX_TAGS_PER_REQUEST,
                "items": {"type": "string", "maxLength": MAX_TAG_LENGTH},
            },
            "metadata": {"type": "object"},
            "origin": _origin_schema(),
            "citations": _citations_schema(),
            "permission_mode": {
                "type": "integer",
                "description": "Unix-style octal permission digits, e.g. 600 or 644",
            },
        },
        ["content"],
        tool_create_memory,
    ),
    "delete_memory": _tool(
        "Delete a memory by ID.",
        {"memory_id": {"type": "string"}},
        ["memory_id"],
        tool_delete_memory,
    ),
    "list_memories": _tool(
        "List memories with optional category/subcategory filter, exact metadata "
        'match (e.g. metadata_eq={"job_id": "J-1"}) and pagination.',
        {
            "exclude_superseded": {"type": "boolean", "default": False},
            "category": {"type": "string"},
            "subcategory": {"type": "string"},
            "tags": {
                "type": "array",
                "maxItems": MAX_TAGS_PER_REQUEST,
                "items": {"type": "string", "maxLength": MAX_TAG_LENGTH},
                "description": "Match memories carrying any supplied tag",
            },
            "limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": MCP_DEFAULT_LIMIT_MAX},
            "offset": {"type": "integer", "default": 0, "minimum": 0, "maximum": MCP_OFFSET_MAX},
            "metadata_eq": {
                "type": "object",
                "maxProperties": METADATA_EQ_MAX_KEYS,
                "additionalProperties": {
                    "type": "string",
                    "maxLength": METADATA_EQ_VALUE_MAX_LENGTH,
                },
                "description": (
                    "Exact-match filter on top-level metadata string fields; "
                    "every pair must match the stored value exactly"
                ),
            },
            "namespace": {
                "type": "string",
                "maxLength": 128,
                "description": (
                    "Optional. List one explicit namespace (for example a "
                    "PINAKES corpus) instead of the caller's default. A "
                    "non-root principal may only name its own namespace; a "
                    "different one is refused."
                ),
            },
        },
        [],
        tool_list_memories,
    ),
    "read_article": _tool(
        (
            "Read one PINAKES wiki article by its slug. A corpus is a "
            "namespace; each article is one memory in it keyed by slug. "
            "`namespace` is required because a slug is unique only inside "
            "one corpus. Returns {found: false} when the corpus holds no "
            "such article; a namespace outside the caller's scope is refused, "
            "and a transport with no authenticated principal (stdio) cannot "
            "name one, so it cannot call this tool."
        ),
        {
            "slug": {
                "type": "string",
                "maxLength": 200,
                "description": "Article slug, e.g. 'guides/onboarding'",
            },
            "namespace": {
                "type": "string",
                "minLength": 1,
                "maxLength": 128,
                "description": "Corpus namespace that owns the article",
            },
        },
        ["slug", "namespace"],
        tool_read_article,
    ),
    "get_stats": _tool(
        "Get MNEMOS system stats: total memories, breakdown by category, compression.",
        {},
        [],
        tool_get_stats,
    ),
    "bulk_create_memories": _tool(
        "Create multiple memories in a single call.",
        {
            "memories": {
                "type": "array",
                "maxItems": MCP_BULK_CREATE_MAX_ITEMS,
                "items": {
                    "type": "object",
                    "properties": {
                        "content": {"type": "string"},
                        "category": {
                            **_nullable_schema({"type": "string"}),
                            "default": "facts",
                        },
                        "subcategory": _nullable_schema({"type": "string"}),
                        "tags": _nullable_schema(
                            {
                                "type": "array",
                                "maxItems": MAX_TAGS_PER_REQUEST,
                                "items": {"type": "string", "maxLength": MAX_TAG_LENGTH},
                            }
                        ),
                        "metadata": _nullable_schema({"type": "object"}),
                        "origin": _nullable_schema(_origin_schema()),
                        "citations": _nullable_schema(_citations_schema()),
                        "verbatim_content": _nullable_schema({"type": "string"}),
                        "permission_mode": _nullable_schema(
                            {
                                "type": "integer",
                                "description": "Unix-style octal permission digits, e.g. 600 or 644",
                            }
                        ),
                    },
                    "required": ["content"],
                },
            },
        },
        ["memories"],
        tool_bulk_create_memories,
    ),
}
