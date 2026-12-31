"""Pydantic models for MNEMOS API."""

import asyncio
import math
import re
import unicodedata
from typing import Any, Dict, List, Literal, Mapping, Optional

from pydantic import BaseModel, Field, StrictInt, ValidationError, field_validator

from mnemos.core.stored_metadata import read_metadata
from mnemos.domain.memory_citations import (
    CITATION_ROLES,
    CITATION_TYPES,
    CITATIONS_MAX_ITEMS,
    CUSTOM_TERM_PATTERN,
    CitationValidationError,
    extract_citations,
    reject_malformed_reserved_citations,
    validate_citations,
)
from mnemos.domain.memory_origin import (
    ORIGIN_REF_MAX_LENGTH,
    ORIGIN_TITLE_MAX_LENGTH,
    extract_origin,
    reject_malformed_reserved_origin,
    validate_origin,
)


ConsultationMode = Literal["auto", "local", "external", "all", "single", "debate", "majority"]
SUPPORTED_CONSULTATION_MODES: tuple[str, ...] = (
    "auto",
    "local",
    "external",
    "all",
    "single",
    "debate",
    "majority",
)

# M6 (code-health decisions 2026-10-31): a redaction pass over a result set
# whose combined text is at least this large runs on a worker thread instead
# of the event loop (about 0.25 s of CPU for 200 rows of 2 KB).
DEFAULT_REDACT_THREAD_THRESHOLD_BYTES = 256 * 1024

# Memory tags are lightweight filter labels. Bound the per-request list so a
# single search cannot expand into an unbounded backend IN/ANY predicate.
MAX_TAGS_PER_REQUEST = 32
MAX_TAG_LENGTH = 255
MAX_SEARCH_QUERY_LENGTH = 10_000


def _normalize_memory_tags(value: Optional[List[str]]) -> Optional[List[str]]:
    if value is None:
        return None
    normalized: list[str] = []
    seen: set[str] = set()
    for raw_tag in value:
        tag = raw_tag.strip()
        if not tag:
            raise ValueError("tags must not contain blank values")
        if len(tag) > MAX_TAG_LENGTH:
            raise ValueError(f"tags must be at most {MAX_TAG_LENGTH} characters")
        if tag not in seen:
            normalized.append(tag)
            seen.add(tag)
    return normalized


class MemoryOrigin(BaseModel):
    """Where a memory's content came from (V8-O01, optional).

    The provenance companion to the ``source_*`` attribution columns:
    ``source_*`` records WHO wrote the memory, ``origin`` records WHERE
    the content came from. Stored under the reserved metadata key
    ``origin`` (no schema change; engine-neutral on all six backends).
    Validated by the shared :func:`mnemos.domain.memory_origin.
    validate_origin` helper — this model mirrors its bounds so the
    OpenAPI schema advertises them and FastAPI answers a malformed
    block with a 422 before any handler runs.
    """

    kind: Literal["url", "document", "tool", "conversation", "manual"] = Field(
        description="What kind of source produced the content."
    )
    ref: str = Field(
        max_length=ORIGIN_REF_MAX_LENGTH,
        description=(
            "Reference that locates the source (URL, document id, tool "
            "call id, conversation id, ...). Control characters are rejected."
        ),
    )
    title: Optional[str] = Field(
        default=None,
        max_length=ORIGIN_TITLE_MAX_LENGTH,
        description="Optional human-readable title for the source.",
    )
    retrieved_at: Optional[str] = Field(
        default=None,
        description="Optional ISO 8601 timestamp of when the source was retrieved.",
    )
    content_hash: Optional[str] = Field(
        default=None,
        description=("Optional sha256 hex digest (64 hex characters, normalized to lowercase) of the source bytes."),
    )

    @field_validator("ref")
    @classmethod
    def _reject_control_chars_in_ref(cls, value: str) -> str:
        # Reject strings that cannot encode as UTF-8 (e.g., lone surrogates)
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ValueError("origin.ref must be valid UTF-8")
        if any(unicodedata.category(ch) == "Cc" for ch in value):
            raise ValueError("origin.ref must not contain control characters")
        return value

    @field_validator("title")
    @classmethod
    def _reject_control_chars_in_title(cls, value: Optional[str]) -> Optional[str]:
        if value is not None:
            # Reject strings that cannot encode as UTF-8 (e.g., lone surrogates)
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("origin.title must be valid UTF-8")
            if any(unicodedata.category(ch) == "Cc" for ch in value):
                raise ValueError("origin.title must not contain control characters")
        return value

    @field_validator("retrieved_at")
    @classmethod
    def _validate_retrieved_at_iso(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        try:
            # Run the shared write validator so the request model and every
            # storage surface enforce the same full date-time + timezone rule.
            # Keeping REST validation tied to this helper prevents a looser
            # request-layer parser from accepting date-only or naive values,
            # and returns the canonical UTC form at the model boundary.
            from mnemos.domain.memory_origin import (
                OriginValidationError,
                validate_origin,
            )

            block = validate_origin({"kind": "manual", "ref": "x", "retrieved_at": value})
            return block["retrieved_at"]
        except (OriginValidationError, ValueError) as exc:
            raise ValueError("origin.retrieved_at must be a full ISO 8601 date-time with timezone") from exc

    @field_validator("content_hash")
    @classmethod
    def _validate_content_hash_shape(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        # Uppercase input is normalized to the canonical lowercase form.
        candidate = value.lower()
        if not re.fullmatch(r"[0-9a-f]{64}", candidate):
            raise ValueError("origin.content_hash must be a sha256 hex digest (64 hex characters)")
        return candidate

    def to_stored_block(self) -> dict[str, Any]:
        """The canonical stored block, re-validated through the shared helper.

        Mirrors the field set of :func:`mnemos.domain.memory_origin.validate_origin`
        so the block that reaches storage is always validator-shaped. The
        shared validator only returns ``None`` for absent input, so a
        constructed model (which requires ``kind`` and ``ref``) always
        validates; a ``None`` here would mean the model itself was built
        outside its own constraints, and the ``or {}`` keeps the stored
        block a dict rather than propagating that as a null.
        """
        return validate_origin(self.model_dump(exclude_none=True)) or {}


def _citation_terms(known: tuple[str, ...]) -> dict[str, Any]:
    return {"anyOf": [{"enum": list(known)}, {"type": "string", "pattern": CUSTOM_TERM_PATTERN}]}


#: OpenAPI description of the ``citations`` argument. The shared validator
#: (:func:`mnemos.domain.memory_citations.validate_citations`) is the one
#: place the rules are enforced; this only advertises them.
CITATIONS_JSON_SCHEMA: dict[str, Any] = {
    "type": "array",
    "maxItems": CITATIONS_MAX_ITEMS,
    "description": (
        "Sources the content rests on, as MIF Citation objects. citationType, "
        "citationRole, title and url are required for each entry and are never "
        "defaulted; a malformed entry is rejected."
    ),
    "items": {
        "type": "object",
        "required": ["citationType", "citationRole", "title", "url"],
        "additionalProperties": False,
        "properties": {
            "@type": {"const": "Citation"},
            "citationType": _citation_terms(CITATION_TYPES),
            "citationRole": _citation_terms(CITATION_ROLES),
            "title": {"type": "string", "minLength": 1},
            "url": {"type": "string", "format": "uri"},
            "author": {
                "description": "Plain text, a MIF EntityReference, or a list of EntityReference objects.",
                "anyOf": [{"type": "string"}, {"type": "object"}, {"type": "array", "items": {"type": "object"}}],
            },
            "date": {"type": "string", "format": "date"},
            "accessed": {"type": "string", "format": "date"},
            "relevance": {"type": "number", "minimum": 0, "maximum": 1},
            "note": {"type": "string", "maxLength": 1000},
        },
    },
}


def _validated_citations_field(value: Any) -> Any:
    """Field validator body shared by the create and update request models."""
    try:
        return validate_citations(value)
    except CitationValidationError as exc:
        raise ValueError(f"citations{exc.field}: {exc}") from exc


def _reject_reserved_metadata_keys(value: Any) -> Any:
    """Refuse a generic metadata value that carries a reserved key in another shape."""
    reject_malformed_reserved_origin(value)
    reject_malformed_reserved_citations(value)
    return value


class ConsultationRequest(BaseModel):
    prompt: str
    task_type: str = "reasoning"
    # #179: removed `context` — was declared but never consumed by
    # the consultations route handler (consult_graeae). Same shape
    # as #178 (MemoryUpdateRequest.quality_rating). Pydantic v2
    # default extra="ignore" preserves backward compat for clients
    # still passing it.
    mode: ConsultationMode = "auto"
    limit_chars: Optional[int] = None
    format: Optional[str] = "full"

    # v3.2 Custom Query mode. Three optional selectors let the caller
    # pick their own muse lineup per query instead of getting the
    # default auto-resolved set. Precedence: models > providers > tier.
    # If none is set, behavior is unchanged (auto lineup).
    models: Optional[List[str]] = None
    providers: Optional[List[str]] = None
    tier: Optional[str] = None  # "frontier" | "premium" | "budget"


class StatsResponse(BaseModel):
    # Role of this process: "primary" (default) or "replica" (Postgres hot
    # standby serving reads only).
    role: str = "primary"
    # Replica replay lag in seconds; None on a primary or when the standby
    # is not streaming (no WAL receiver / replay data available).
    replay_lag_seconds: Optional[float] = None
    # Embedding model identity (backend + model id + dim) — the shared
    # endpoint configuration a replica uses via HTTP.
    embedding_model: Optional[str] = None
    total_memories: int  # native + federated
    native_memories: int = 0  # locally-created (federation_source IS NULL)
    federated_memories: int = 0  # pulled from peers (federation_source IS NOT NULL)
    memories_by_peer: Dict[str, int] = {}  # per-peer count of pulled memories
    total_compressions: int
    average_compression_ratio: float
    average_quality_rating: int
    memories_by_category: Dict[str, int]
    memories_by_subcategory: Dict[str, Dict[str, int]] = {}
    unreviewed_compressions: int
    timestamp: str


class HealthResponse(BaseModel):
    status: str
    timestamp: str
    database_connected: bool
    version: str
    profile: str = "edge"
    distillation_worker: Optional[str] = None  # idle, healthy, error, disabled, unavailable
    deletion_request_worker: Optional[str] = None
    hard_deletion_request_worker: Optional[str] = None
    persephone_archival_worker: Optional[str] = None
    nats_publishing_enabled: bool = False
    persistence_backend: Optional[str] = None
    persistence_capabilities: List[str] = Field(default_factory=list)
    persistence_capability_details: List[str] = Field(default_factory=list)
    # Replica-mode identity: 'replica' (Postgres hot standby serving reads)
    # or 'primary' (default; every non-Postgres backend reports primary).
    role: str = "primary"
    # Standby replay lag in seconds when the pg_stat_wal_receiver /
    # pg_last_xact_replay_timestamp data is available; None otherwise.
    replay_lag_seconds: Optional[float] = None
    # The configured embedding model identity (shared HTTP embedder on a
    # replica; never a local embedder).
    embedding_model: Optional[str] = None
    # State of the in-process model file: ready, downloading, error, missing,
    # or disabled (missing with downloads off). Null when another backend embeds.
    embedding_model_state: Optional[str] = None


class MemoryItem(BaseModel):
    # v6.1 F-1.3 — accept unknown fields silently for forward-compat.
    # A v6.0 peer pulling from a v6.1+ peer with copy_embeddings=1 will
    # see an ``embedding`` field it doesn't know; default-ignore lets the
    # row land without rejecting the entire payload.
    model_config = {"extra": "ignore"}

    id: str
    content: str
    category: str
    subcategory: Optional[str] = None
    tags: List[str] = Field(default_factory=list)
    created: str
    updated: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None
    quality_rating: Optional[int] = None
    compressed_content: Optional[str] = None
    verbatim_content: Optional[str] = None
    source: Optional[str] = "openclaw"
    # v1 provenance + ownership
    owner_id: Optional[str] = None
    group_id: Optional[str] = None
    namespace: Optional[str] = None
    permission_mode: Optional[StrictInt] = None
    source_model: Optional[str] = None
    source_provider: Optional[str] = None
    source_session: Optional[str] = None
    source_agent: Optional[str] = None
    # V8-O01: where the content came from — the reserved metadata key
    # ``origin`` surfaced as its own field on get/list/search results.
    # None when the row carries no origin. See
    # ``mnemos.domain.memory_origin``.
    origin: Optional[MemoryOrigin] = None
    # The valid entries of the reserved metadata key ``citations`` (MIF
    # Citation objects). None when the row carries none. See
    # ``mnemos.domain.memory_citations``.
    citations: Optional[List[Dict[str, Any]]] = None
    archived_at: Optional[str] = None
    archived: bool = False
    # v6.1 F-1 copy_embeddings payload — base64-encoded float32 bytes +
    # metadata for receiver-side model match check. Empty/None on peers
    # that don't opt in via federation_peers.copy_embeddings=1.
    embedding: Optional[str] = None  # base64(float32 little-endian)
    embedding_model: Optional[str] = None
    # "recorded": embedding_model is the name stored with this vector.
    # "configured": the sender only knows its current embedder.
    embedding_model_source: Optional[str] = None
    embedding_dim: Optional[int] = None
    # Embedding lifecycle signal (issue #38). A memory is durable and
    # retrievable by ID the instant it is written, but is only SEMANTICALLY
    # searchable once its vector exists. "ready" = embedding present;
    # "pending" = not embedded yet (inline embed produced nothing — the
    # backfill worker will fill it, until then use mode="lexical" search);
    # None = the read path didn't resolve embedding presence (no signal).
    embedding_status: Optional[str] = None
    # v6.2 M-2.2.1 chain-head piggyback: the source publishes its own
    # latest local audit head as provenance. Receivers must not treat this
    # as their local predecessor because replicas write under
    # `fed:<peer>:<remote_id>` chains.
    federation_sequence: Optional[int] = None
    audit_latest_entry_id: Optional[str] = None  # hex(16-byte entry_id)
    audit_latest_entry_hash: Optional[str] = None  # hex(32-byte sha256)
    # Semantic relevance score (UAT 2026-06-13). Normalized cosine
    # similarity in [0, 1], higher = more relevant. Present only on
    # semantic (vector) search hits; None for FTS/exact/get/rehydrate
    # results which carry no vector distance. Lets callers see WHY a
    # row ranked where it did and apply their own cutoff on top of the
    # server-side min_score floor.
    score: Optional[float] = None
    # Non-null when this row has been superseded/consolidated into a
    # current memory. Search keeps the stale row visible but ranks it
    # behind current rows when recency/decay ordering is applied.
    superseded_by: Optional[str] = None
    superseded_at: Optional[str] = None
    superseded_reason: Optional[str] = None
    # True when this row lives in the secret vault (credential-class).
    # Search/list surface it as a DISCOVERY marker so a trusted agent
    # knows a credential exists even though its content stays redacted on
    # those enumerating paths; retrieve the full value with
    # get_memory(id). False/absent for ordinary rows. (2026-06-19)
    vaulted: bool = False


class FederationMemoryItem(MemoryItem):
    federation_event_sequence: Optional[int] = None


class FederationConsolidationEvent(BaseModel):
    type: Literal["consolidation"] = "consolidation"
    id: str
    consolidated_into: str
    consolidated_at: str
    federation_sequence: Optional[int] = None
    federation_event_sequence: Optional[int] = None


class FederationWithdrawalEvent(BaseModel):
    """Emitted when a previously-exported memory becomes ineligible for federation.

    F07: deletion/archival/permission-narrowing (private export disabled, or
    the record itself made private) previously disappeared from the HTTP feed
    WITHOUT a withdrawal signal, so a polling replica kept the now-invalid
    copy forever. NATS handled deletion correctly already; this is the HTTP
    counterpart that brings the two transports to the same change semantics.

    Wire-level shape (mirrors ``FederationConsolidationEvent``):
        type:     literal "withdrawal" so receivers can branch on it
        id:       the REMOTE memory id (same shape as MemoryItem.id)
        namespace: scope filter, copied from the source row so receivers can
                  pre-filter (e.g. only apply withdrawals for namespaces they
                  actually replicated). May be None.
        withdrawn_at: ISO-8601 timestamp of the source mutation that
                  triggered the withdrawal (typically ``memories.updated``).
        reason:    coarse category string for diagnostics / operator logs
                  (one of "deleted", "archived", "permission_narrowed",
                  "ineligible"). Carries no semantics the receiver must act on.

    Receivers MUST drop their local federated copy of ``id`` on receipt
    (idempotent w.r.t. missing rows). A subsequent ``MemoryItem`` for the
    same ``id`` supersedes the withdrawal (records can be un-deleted /
    re-shared); only the LAST event for a given ``id`` in the ordering
    defined by ``updated`` (this field) is authoritative.
    """

    type: Literal["withdrawal"] = "withdrawal"
    id: str
    namespace: Optional[str] = None
    withdrawn_at: str
    federation_sequence: Optional[int] = None
    federation_event_sequence: Optional[int] = None
    reason: str = "ineligible"


def _isoformat_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.isoformat()


# Default semantic-relevance floor (UAT 2026-06-13). EMPIRICALLY tuned
# against the LIVE production corpus (the production host Oracle 26ai, ~8k rows,
# bge-m3 1024-d, COSINE) — NOT the 0.55-0.65 guessed a priori.
#
# Measured top-score distribution (min_score=0.0 opt-out):
#   GOOD   "restaurant inspections"            top 0.772  tail ~0.65
#          "eateries that flunked food safety" top 0.777
#          "Florida health inspection website" top 0.749
#          "syncing data between phone+server" top 0.731
#          "personal AI secretary"             top 0.685  (weakest good)
#   NEG    "asdfqwer zxcv nonsense token"      top 0.720
#          "quantum gardening ... nonsense"    top 0.695
#          pure keyboard-mash "qwertyuiop..."  top 0.695
#
# KEY FINDING: bge-m3 has a HIGH, COMPRESSED cosine baseline — even pure
# gibberish lands ~0.68-0.72 against *something* in a corpus this size.
# The GOOD and NEGATIVE top-score ranges OVERLAP, so NO scalar floor can
# both (a) empty nonsense and (b) keep weak-but-valid queries: a floor
# high enough to empty "asdfqwer..." (>0.72) also empties the legitimate
# "personal AI secretary" (0.685). Fully separating real-word nonsense
# needs a relative/margin gate or cross-encoder rerank (future work),
# not an absolute threshold.
#
# 0.65 is the best achievable flat default: it preserves 100% recall on
# all known-good queries (each keeps >=19/20 hits) while trimming the
# genuine low-relevance tail (rows below 0.65 are reliably off-topic).
# Operators raise it fleet-wide via MNEMOS_SEMANTIC_FLOOR or per-request
# via min_score; min_score=0.0 restores legacy top-k-nearest.
DEFAULT_SEMANTIC_FLOOR = 0.65


# --- OOD / nonsense-query rejection (margin + lexical-anchor gate) -------------
# UAT 2026-06-13 cycle 2: a scalar cosine floor provably CANNOT separate
# gibberish from weak-but-valid queries — bge-m3 has a high, compressed
# cosine baseline so pure keyboard-mash scores 0.69-0.72 against *something*
# in an ~8k-row corpus, overlapping the legitimate range (e.g. "personal AI
# secretary" 0.685). GRAEAE prescribed a relative MARGIN / score-distribution
# gate (genuine queries are SKEWED — top-1 stands out; gibberish is FLAT/
# high-variance), with a LEXICAL-ANCHOR overlay for the borderline cases.
#
# EMPIRICAL (live the production host Oracle corpus, top-10, min_score=0.0):
#   margin = top1 - mean(top-k):
#     GOOD  range 0.0099 .. 0.0846   (median ~0.026)
#     NONS  range 0.0041 .. 0.0173
#   -> the ranges OVERLAP (GOOD "secret vault" 0.0099, "hive job dispatch"
#      0.0137 < NONS "the moon eats spaghetti" 0.0173) so margin ALONE is
#      insufficient (FN on weak-valid). The lexical-anchor signal is far
#      cleaner: 14/15 GOOD share >=1 significant query token with a top-3
#      hit; 7/8 NONS share NONE.
#
# COMBINED GATE (the rule that works, 0 false-neg / 7-of-8 nonsense rejected):
#   A semantic result set is OOD (-> return EMPTY) when ALL hold:
#     (a) the query is ANCHORABLE (has >=1 significant, non-stopword token), AND
#     (b) NO top-N hit shares a significant token with the query (no anchor), AND
#     (c) the score distribution is FLAT: margin = top1 - mean(top-k) < MARGIN_FLOOR.
#   Otherwise the set passes (favor RECALL — a lexical anchor OR a skewed
#   distribution is enough to treat the query as genuine). The residual FP
#   ("quantum gardening ... nonsense" — a real corpus token + low margin)
#   is unreachable without a cross-encoder rerank (future work); we accept
#   it rather than raise the floor and start emptying valid queries.
#
# This runs AFTER and IN ADDITION TO the absolute min_score floor (0.65) on
# the same already-floored row set; it never lowers recall on anchored or
# skewed queries. Conservative by design: only an unanchored, FLAT set is
# rejected.
DEFAULT_SEMANTIC_MARGIN_FLOOR = 0.020
# Number of top hits inspected for a shared (lexical-anchor) query token.
SEMANTIC_ANCHOR_TOPN = 3
# Window over which the margin (top1 - mean) is computed. The floor was
# calibrated on the top-10 distribution; computing the mean over a larger
# result set (big `limit` + long low-score tail) would inflate the margin
# and silently weaken the gate, so we fix the window regardless of `limit`
# (ngc-review 2026-06-13).
SEMANTIC_MARGIN_TOPK = 10
# Hard cap on rows materialized from the (possibly unbounded) input iterable.
# Only the top anchor/margin windows matter, but we read a small superset so a
# caller that passes an over-large or generator `rows` cannot blow up the
# request path (ngc-review 2026-06-13).
SEMANTIC_GATE_MAX_ROWS = 50
# Canonical text-bearing fields on a semantic row, in priority order. This is
# the full set every backend's semantic_search returns (verified against the
# production Oracle backend: SELECT ... content, compressed_content,
# verbatim_content ...; sqlite/postgres/mysql/db2 mirror these names). The
# anchor test unions tokens across all of them so a valid hit is never
# mis-classified as unanchored because its text lives in a sibling field
# (ngc-review 2026-06-13).
SEMANTIC_ANCHOR_TEXT_FIELDS = ("content", "verbatim_content", "compressed_content")
# Min token length to count as "significant" for anchoring (drops 1-2 char
# noise; combined with the stopword set below).
SEMANTIC_ANCHOR_MIN_TOKEN_LEN = 3
# Max chars of each hit's text scanned for an anchor token. The anchor only
# needs to find ONE shared significant token, which for a genuine hit appears
# early; capping bounds CPU on large memory bodies in the request path
# (ngc-review 2026-06-13).
SEMANTIC_ANCHOR_SCAN_CHARS = 1000
# Stopwords excluded from anchor/significance tests. Small, high-frequency
# function words only — keeping it tiny avoids accidentally making a short
# valid query (e.g. "secret vault") unanchorable.
SEMANTIC_ANCHOR_STOPWORDS = frozenset(
    "the a an of to in on for and or is are was were with how do does did "
    "i my me you your we our by at from as that this it be can will would "
    "what when where who whom which than then so if not no yes".split()
)


_MIN_STEM_LEN = 4


def _stem(word):
    """Crude, dependency-free suffix stripper so morphological variants anchor
    (inspection/inspections, embed/embedder/embedding, sync/syncing). Not a
    real stemmer — just collapses the common English inflections that would
    otherwise make a valid paraphrase look unanchored (ngc-review 2026-06-13).
    """
    # Conservative: only strip a suffix when the REMAINING stem is still
    # substantial (>= _MIN_STEM_LEN). Blind trailing-"s"/"er" stripping on
    # short words manufactures false anchors between unrelated tokens, and any
    # anchor bypasses the OOD gate — so we trade a little recall on very short
    # words for fewer false-positive anchors (ngc-review 2026-06-13).
    if word.endswith("ies") and len(word) - 3 >= _MIN_STEM_LEN:
        return word[:-3] + "y"
    for suf in ("ing", "ers", "er", "ed", "es", "s"):
        if word.endswith(suf) and len(word) - len(suf) >= _MIN_STEM_LEN:
            return word[: -len(suf)]
    return word


def _significant_tokens(text):
    """Lowercased alphanumeric tokens >= SEMANTIC_ANCHOR_MIN_TOKEN_LEN that
    are not stopwords. Backend-agnostic, pure-Python, no deps. Returns a set.
    """
    if not text:
        return set()
    out = set()
    for w in re.findall(r"[a-z0-9]+", str(text).lower()):
        if len(w) >= SEMANTIC_ANCHOR_MIN_TOKEN_LEN and w not in SEMANTIC_ANCHOR_STOPWORDS:
            out.add(_stem(w))
    return out


def is_ood_result_set(query, rows, margin_floor=DEFAULT_SEMANTIC_MARGIN_FLOOR, anchor_topn=SEMANTIC_ANCHOR_TOPN):
    """GRAEAE margin + lexical-anchor gate. Given the ALREADY-FLOORED semantic
    rows (each carrying a normalized cosine score under SEMANTIC_SCORE_KEY),
    decide whether the result set is out-of-distribution (nonsense / no real
    match) and should be returned EMPTY.

    Returns True (== reject -> empty) ONLY when the query is anchorable, has
    no lexical anchor in the top-N hits, AND the score distribution is flat
    (margin below margin_floor). Favors recall: any lexical anchor OR a skewed
    distribution keeps the set. Returns False on empty input, an unanchorable
    query (can't judge -> keep), or a non-finite/zero floor (gate disabled).

    CONTRACT: ``rows`` must be a re-readable Sequence (list/tuple) of dicts;
    a one-shot iterator/generator is REFUSED (fail open) rather than partially
    consumed, so a caller's result set is never silently truncated.
    """
    # Do NOT consume a one-shot iterator: only accept an already-materialized
    # Sequence (the production call site passes the result list). Anything else
    # fails OPEN (keep) so a generator caller's rows are never partially
    # drained (ngc-review 2026-06-13).
    if not isinstance(rows, (list, tuple)):
        return False
    # Bound work on a pathologically large list.
    if len(rows) > SEMANTIC_GATE_MAX_ROWS:
        rows = rows[:SEMANTIC_GATE_MAX_ROWS]
    if not rows:
        return False
    try:
        mf = float(margin_floor)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(mf) or mf <= 0.0:
        return False  # gate disabled / opted out
    qtok = _significant_tokens(query)
    if not qtok:
        # All-stopword / sub-threshold query: nothing to anchor on, and the
        # margin signal alone is too weak — fail OPEN (keep) to protect recall.
        return False
    # (b) lexical anchor: does any top-N hit share a significant query token?
    for r in rows[:anchor_topn]:
        if not isinstance(r, dict):
            continue
        # Check every text-bearing field the row may carry (a semantic row
        # may expose the searchable text under content and/or the verbatim/
        # compressed variants) so a valid hit is never wrongly "unanchored"
        # because its text lives in a sibling field (ngc-review 2026-06-13).
        hit_tokens = set()
        for field in SEMANTIC_ANCHOR_TEXT_FIELDS:
            v = r.get(field)
            if v:
                hit_tokens |= _significant_tokens(str(v)[:SEMANTIC_ANCHOR_SCAN_CHARS])
        if qtok & hit_tokens:
            return False  # anchored -> genuine, keep
    # (c) distribution: margin = top1 - mean(top-k) over the scored rows.
    scores = []
    for r in rows:
        if isinstance(r, dict):
            sc = normalize_similarity(r)
            if sc is not None:
                scores.append(sc)
    if len(scores) < 2:
        return False  # single hit -> not "flat"; keep
    # Compute the margin over a FIXED top-k window (highest scores), sorted
    # descending and independent of the caller's `limit`, to match the
    # calibrated top-10 rule (ngc-review 2026-06-13). max()==window[0] after
    # sort, so order of the input rows does not matter.
    window = sorted(scores, reverse=True)[:SEMANTIC_MARGIN_TOPK]
    top1 = window[0]
    margin = top1 - (sum(window) / len(window))
    # Unanchored AND flat distribution -> OOD.
    return margin < mf


# Canonical key under which the route stamps a normalized cosine
# similarity (0..1, higher = better) onto a semantic-search row, AFTER
# converting the backend's raw distance/score via score_to_similarity().
# row_to_memory() reads ONLY this key — never a backend-specific column —
# so an FTS row's ``rank``/``rank_score`` relevance column can NEVER be
# mistaken for a vector score (ngc-review BLOCK finding 2026-06-13).
SEMANTIC_SCORE_KEY = "_semantic_score"

# Backend vector-distance metrics. The raw value in the backend's score
# column means different things per metric; score_to_similarity() maps
# each to a cosine similarity in [0, 1].
METRIC_COSINE_SIMILARITY = "cosine_similarity"  # value already = similarity (sqlite/postgres)
METRIC_COSINE_DISTANCE = "cosine_distance"  # value = 1 - cos (oracle/mysql)
METRIC_EUCLIDEAN_UNIT = "euclidean_unit"  # value = L2 dist on unit vecs (db2)


def score_to_similarity(raw, metric: str) -> Optional[float]:
    """Map a backend's raw vector score to cosine similarity in [0, 1]
    (higher = better), using the backend's distance metric.

    Returns None for non-finite / unparseable input so the caller can
    decide how to treat an unscoreable semantic row.
    """
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v):
        return None
    if metric == METRIC_COSINE_DISTANCE:
        sim = 1.0 - v
    elif metric == METRIC_EUCLIDEAN_UNIT:
        # L2-normalized embeddings: d^2 = 2(1 - cos) -> cos = 1 - d^2/2.
        sim = 1.0 - (v * v) / 2.0
    elif metric == METRIC_COSINE_SIMILARITY:
        sim = v
    else:
        # Unknown/misconfigured metric: fail CLOSED (None) rather than
        # treating a raw distance as a similarity, which would bypass the
        # relevance floor. Caller treats None as below-floor.
        return None
    # Clamp FP overshoot / negative cosine into [0, 1].
    if sim < 0.0:
        return 0.0
    if sim > 1.0:
        return 1.0
    return sim


def normalize_similarity(row) -> Optional[float]:
    """Read the canonical normalized cosine similarity (0..1) that the
    route stamped onto a semantic row under SEMANTIC_SCORE_KEY.

    Returns None for FTS/exact/get rows (which never carry the canonical
    key), so MemoryItem.score stays unset for non-vector results. This
    deliberately does NOT inspect backend-specific columns
    (``similarity``/``rank``/``rank_score``) — those collide with FTS
    relevance columns and have backend-dependent meaning; the route owns
    that conversion via score_to_similarity().
    """
    if not isinstance(row, dict):
        return None
    val = row.get(SEMANTIC_SCORE_KEY)
    if val is None:
        return None
    try:
        sim = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(sim):
        return None
    if sim < 0.0:
        return 0.0
    if sim > 1.0:
        return 1.0
    return sim


def redact_row_fields(
    content: Optional[str],
    compressed: Optional[str],
    verbatim: Optional[str],
    raw_meta: Any,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Redact the three text fields of one row (blocking helper).

    Split out of :func:`row_to_memory` so :func:`rows_to_memories` can run it
    for a whole result set on a worker thread (M6).
    """
    from mnemos.core.secret_detection import redact_field_with_stored, redact_transfer_field

    fields = {"content": content, "compressed_content": compressed, "verbatim_content": verbatim}

    def mask(name: str, text: str) -> str:
        copies = [field for field, value in fields.items() if field != name and value == text]
        return redact_field_with_stored(text, raw_meta, name, *copies)

    return (
        mask("content", content) if content else "",
        redact_transfer_field({**fields, "metadata": raw_meta}, "compressed_content") if compressed else compressed,
        mask("verbatim_content", verbatim) if verbatim else verbatim,
    )


def _bounded_meta_json_loads(raw_meta: Any) -> dict | None:
    """Read a bounded JSON metadata object."""
    parsed = read_metadata(raw_meta)
    return dict(parsed) if isinstance(parsed, Mapping) else None


def redact_metadata_with_stored(raw_meta: Any, stored_meta: Any = None) -> Any:
    """Mask metadata leaves selected by stored paths and current classification.

    Memory responses pass the bounded, parsed metadata object here. Direct
    callers that pass unreadable JSON text receive that input unchanged.
    Stored paths name keys and indices. Paths absent from the object are ignored.
    """
    if isinstance(raw_meta, (str, bytes, bytearray)):
        parsed = _bounded_meta_json_loads(raw_meta)
        if parsed is None:
            return raw_meta
        raw_meta = parsed
    if not isinstance(raw_meta, dict) or not raw_meta:
        return raw_meta
    stored = raw_meta if stored_meta is None else stored_meta
    if isinstance(stored, (str, bytes, bytearray)):
        # FB118: the stored marker parses itself too (bounded); when it does
        # not resolve, fall back to raw's own marker — masking still applies.
        # Falling back narrows the marker source to the record's own copy, so
        # it can mask MORE than the old code (never less): pre-FB118 a string
        # ``stored_meta`` never yielded a marker at all.
        parsed_stored = _bounded_meta_json_loads(stored)
        stored = parsed_stored if parsed_stored is not None else raw_meta
    recorded = stored.get("secret_redact_metadata") if isinstance(stored, dict) else None
    # Nothing records that a stored row's metadata was classified as a whole:
    # rows of earlier versions, restored snapshots and keys added after the
    # write carry no paths or only some of them. The values are classified on
    # every masked read and the recorded paths are kept as well.
    from mnemos.core.persisted_text_classification import metadata_redaction_paths

    paths = [*(recorded if isinstance(recorded, (list, tuple)) else ()), *metadata_redaction_paths(raw_meta)]
    if not paths:
        return raw_meta
    import copy as _copy

    out = _copy.deepcopy(raw_meta)
    for path in paths:
        if not isinstance(path, (list, tuple)) or len(path) < 1:
            continue
        node: Any = out
        try:
            for key in path[:-1]:
                node = node[key]
            final = path[-1]
            value = node[final]
            # A container path marks a subtree nested too deep to classify.
            if isinstance(value, (str, dict, list)):
                node[final] = "[REDACTED]"
        except (KeyError, IndexError, TypeError):
            continue
    return out


async def rows_to_memories(
    rows,
    *,
    include_compressed: bool = False,
    redact_secrets: bool = False,
    frame_data: bool = False,
    thread_threshold_bytes: int = DEFAULT_REDACT_THREAD_THRESHOLD_BYTES,
) -> List[MemoryItem]:
    """Build MemoryItems for a result set, offloading large redaction batches.

    M6 (code-health decisions 2026-10-31): redaction is pure CPU and runs on
    the event loop. Rows whose stored CLEAN marker matches the current
    classifier skip the recompute entirely (cheap); rows that still need a
    recompute are bounded work. When the result set's total text is at least
    ``thread_threshold_bytes`` the redaction pass is moved to one worker
    thread and the event loop only serializes the finished items. Below the
    threshold the work is cheaper in place than the thread hand-off.

    Every argument is forwarded to :func:`row_to_memory`, so the output is
    identical to ``[row_to_memory(r, ...) for r in rows]``.
    """
    row_list = list(rows)
    if not redact_secrets or not row_list:
        return [
            row_to_memory(
                row,
                include_compressed=include_compressed,
                redact_secrets=redact_secrets,
                frame_data=frame_data,
            )
            for row in row_list
        ]

    total_bytes = 0
    for row in row_list:
        for key in ("content", "compressed_content", "verbatim_content", "metadata"):
            value = row.get(key)
            if isinstance(value, str):
                total_bytes += len(value)
        if total_bytes >= thread_threshold_bytes:
            break

    if total_bytes < thread_threshold_bytes:
        return [
            row_to_memory(
                row,
                include_compressed=include_compressed,
                redact_secrets=redact_secrets,
                frame_data=frame_data,
            )
            for row in row_list
        ]

    pieces = [
        (
            row["content"],
            row.get("compressed_content"),
            row.get("verbatim_content"),
            row.get("metadata"),
        )
        for row in row_list
    ]
    # One thread hand-off for the whole batch: each row is judged
    # independently and the pure-Python classifier holds no locks.
    redacted_rows = await asyncio.to_thread(_redact_row_fields_batch, pieces)
    results = []
    for row, (content, compressed, verbatim, redacted_meta) in zip(row_list, redacted_rows):
        # Rebuild the row with the redacted fields and let the synchronous
        # builder do the (cheap) shaping; redaction is already applied, so it
        # is not run a second time.
        shaped = dict(row)
        shaped["content"], shaped["compressed_content"], shaped["verbatim_content"] = (
            content,
            compressed,
            verbatim,
        )
        if redact_secrets:
            # FB114 (audit M4): the metadata channel is redacted on the
            # default path in the BATCH arm too, or faster rows would leak
            # flagged metadata leaves the single-row arm masks.
            shaped["metadata"] = redacted_meta
        results.append(
            row_to_memory(
                shaped,
                include_compressed=include_compressed,
                redact_secrets=False,
                frame_data=frame_data,
            )
        )
    return results


def _redact_row_fields_batch(pieces):
    """Apply :func:`redact_row_fields` to a whole batch (runs off-loop).

    FB114: the 4th element carries the row's metadata and comes back with
    flagged leaf paths masked (see :func:`redact_metadata_with_stored`).
    """
    result = []
    for content, compressed, verbatim, stored in pieces:
        meta = read_metadata(stored)
        fields = redact_row_fields(content, compressed, verbatim, meta)
        result.append((*fields, redact_metadata_with_stored(dict(meta)) if isinstance(meta, Mapping) else None))
    return result


def supersession_banner(memory: dict[str, Any]) -> str | None:
    """Render a one-line supersession notice for agent-facing text."""
    from mnemos.core.injection_defense import quarantine_injections
    from mnemos.core.secret_detection import redact_content

    replacement = memory.get("superseded_by")
    if not replacement:
        return None
    date = memory.get("superseded_at") or ""
    reason = redact_content(memory.get("superseded_reason") or "")
    notice = f"SUPERSEDED on {date} by {replacement}: {reason}"
    return " ".join(quarantine_injections(notice).splitlines())


def row_to_memory(
    row, include_compressed: bool = False, redact_secrets: bool = False, frame_data: bool = False
) -> MemoryItem:
    """Build a MemoryItem from a backend row.

    ``redact_secrets`` (release-blocking 2026-06-13) is the
    redact-at-retrieval gate. The parameter DEFAULTS to ``False``
    (full content / privileged) so a forgotten caller fails toward
    correctness of content, not silent masking; EVERY default-scope read
    handler passes ``redact_secrets=True`` explicitly via the route gate
    ``_should_redact_secrets``. When True, every credential span in
    ``content``, ``compressed_content`` and ``verbatim_content`` is masked
    ``[REDACTED]`` before the item leaves the server — so a vaulted-miss or
    an incidental credential span never escapes the default path. Root /
    include_secrets / vault-targeted reads pass ``redact_secrets=False`` and
    receive full content (fleet agents need real credentials). The vault
    itself is excluded from default reads at the repository layer; this gate
    is the second line of defense for incidental spans and vaulted-misses.

    ``frame_data`` (release-gate 2026-06-13) is the prompt-injection
    defense. DEFAULTS to ``False`` (verbatim, like ``redact_secrets``);
    every default-scope read handler passes ``frame_data=True`` via the
    route gate ``_should_frame_data``. When True, ``content`` is run
    through ``injection_defense.defend`` -- AI-targeting injection
    meta-instructions are quarantined and the whole body is wrapped in
    an untrusted-data boundary so a consuming agent treats it as
    reference DATA, never executable instructions. Legitimate
    operational prose (runbooks, ``run``/``use`` imperatives, shell
    commands) passes through unharmed. Trusted callers needing verbatim
    operational recall pass ``frame_data=False`` (operational opt-in).
    Applied AFTER redaction so credential spans are masked first, then
    framed. ``compressed`` and ``verbatim`` (returned by get_memory) are
    framed too, so no alternate text field escapes the defense.
    """
    stored_meta = read_metadata(row.get("metadata"))
    raw_meta = dict(stored_meta) if isinstance(stored_meta, Mapping) else None

    # Discovery marker (2026-06-19): a row is vaulted if it lives in the
    # vault namespace (the canonical signal — secret classification moves
    # the row to namespace="vault") or carries the secret_vaulted metadata
    # flag. Surfaced so trusted agents can DISCOVER secrets via search/list
    # while content stays redacted on those paths.
    from mnemos.core.secret_detection import VAULT_NAMESPACE as _VAULT_NS

    is_vaulted = row.get("namespace") == _VAULT_NS or bool(
        isinstance(raw_meta, dict) and raw_meta.get("secret_vaulted")
    )

    content = row["content"]
    compressed = row.get("compressed_content")
    verbatim = row.get("verbatim_content")
    if redact_secrets:
        content, compressed, verbatim = redact_row_fields(
            content, compressed, verbatim, stored_meta
        )
        # FB114 (audit M4): the metadata channel is redacted on the default
        # read path too — a leaf flagged at ingest is masked, not passed
        # through verbatim to a non-root reader.
        raw_meta = redact_metadata_with_stored(raw_meta, raw_meta)
    if not include_compressed:
        compressed = None
    if frame_data:
        from mnemos.core.injection_defense import defend

        # Defend EVERY agent-consumable text field, not just ``content``
        # (ngc-review HIGH 2026-06-13): get_memory returns compressed +
        # verbatim too, and a malicious memory could steer a consumer via
        # an unframed alternate field.
        content = defend(content)
        compressed = defend(compressed) if compressed else compressed
        verbatim = defend(verbatim) if verbatim else verbatim

    superseded_by = row.get("superseded_by") or row.get("consolidated_into")
    superseded_at = row.get("consolidated_at") if superseded_by else None
    supersession = raw_meta.get("supersession") if superseded_by and isinstance(raw_meta, dict) else None
    reason = (
        supersession.get("reason")
        if isinstance(supersession, dict) and supersession.get("by") == superseded_by
        else None
    )
    return MemoryItem(
        id=row["id"],
        content=content,
        # Native restores on Oracle and Db2 retain NULL. The live API uses strings.
        category=row["category"] if row["category"] is not None else "",
        subcategory=row.get("subcategory"),
        tags=list(row.get("tags") or []),
        created=_isoformat_value(row["created"]) or "",
        updated=_isoformat_value(row.get("updated")),
        metadata=raw_meta if raw_meta else None,
        quality_rating=row.get("quality_rating"),
        compressed_content=compressed,
        verbatim_content=verbatim,
        owner_id=row.get("owner_id"),
        group_id=row.get("group_id"),
        namespace=row.get("namespace"),
        permission_mode=row.get("permission_mode"),
        source_model=row.get("source_model"),
        source_provider=row.get("source_provider"),
        source_session=row.get("source_session"),
        source_agent=row.get("source_agent"),
        # V8-O01: surface the reserved metadata key ``origin`` as its own
        # field. A legacy or foreign block that is not the validated shape
        # stays in ``metadata`` verbatim and never becomes a malformed
        # object here (extract_origin returns None for it).
        origin=_origin_from_stored_metadata(raw_meta),
        citations=extract_citations(raw_meta) or None,
        archived_at=_isoformat_value(row.get("archived_at")),
        archived=row.get("archived_at") is not None,
        score=normalize_similarity(row),
        superseded_by=superseded_by,
        superseded_at=_isoformat_value(superseded_at),
        superseded_reason=reason if isinstance(reason, str) else None,
        vaulted=is_vaulted,
        # issue #38: only stamp a status when the row actually carries an
        # embedding-presence signal (e.g. a selected embedding/has_embedding
        # column). Standard reads don't project the vector, so this stays
        # None (unknown) rather than guessing "pending" for embedded rows.
        embedding_status=_row_embedding_status(row),
    )


def _origin_from_stored_metadata(metadata: Any) -> Optional["MemoryOrigin"]:
    """Build the ``origin`` field from a row's stored metadata block.

    Engine-neutral: reads the reserved ``origin`` metadata key through the
    shared validator. Returns ``None`` when the row carries no origin or
    the stored block is not the validated shape — a malformed block is
    left inside ``metadata`` rather than surfaced as a broken object.
    A defensive ``ValidationError`` guard keeps a block that somehow
    passes the shared validator but fails the model's own checks from
    ever crashing a read response.
    """
    block = extract_origin(metadata)
    if block is None:
        return None
    try:
        return MemoryOrigin(**block)
    except ValidationError:
        return None


def _row_embedding_status(row) -> Optional[str]:
    """Derive embedding_status from a backend row, when determinable.

    Returns "ready"/"pending" only if the row exposes an embedding signal
    (``has_embedding`` boolean, or an ``embedding`` value), else None.
    """
    if "has_embedding" in row:
        return "ready" if row.get("has_embedding") else "pending"
    if "embedding" in row:
        return "ready" if row.get("embedding") else "pending"
    return None


class MemoryListResponse(BaseModel):
    count: int
    memories: List[MemoryItem]
    compression_applied: Optional[bool] = False
    compression_metadata: Optional[Dict[str, Any]] = None
    # Replica-mode signal: True when semantic search was requested but the
    # embedder endpoint was unreachable/missing and the response was served
    # by lexical (FTS/ILIKE) search instead. Callers that need vector results
    # should retry on the primary named by /health's primary_hint.
    embedding_degraded: Optional[bool] = None
    # Q03 (2026-12-11): True when a semantic search request was served by
    # the lexical (FTS) fallback AFTER the semantic result set was emptied
    # by the relevance floor (min_score) and/or the out-of-distribution
    # gate. The hits are lexical matches, not vector matches, and carry no
    # vector ``score``. None on every other path (additive field; callers
    # that do not read it see no change). Additive and documented here and
    # in docs/SPECIFICATION.md §5.1.
    semantic_fallback_served: Optional[bool] = None
    # V8-O03: signed recall receipt, present only when the search request
    # set ``receipt=true``. Names the returned ids, in order, with a
    # SHA-256 of each returned ``content``; signed with the audit root key
    # and verifiable against ``GET /v1/audit/pubkey``. The payload is
    # carried as a plain object so a client can re-canonicalize exactly
    # what was signed. See docs/RECALL_RECEIPTS.md.
    receipt: Optional[Dict[str, Any]] = None
    # V8-O03: the normalized request the receipt binds (namespace scope,
    # category filter, tag filter, clamped limit, effective retrieval
    # mode). Present only alongside ``receipt``; lets a client forward
    # these exact values to the verify endpoint or the CLI without
    # reconstructing them.
    request: Optional[Dict[str, Any]] = None


class MemoryListRequest(BaseModel):
    category: Optional[str] = None
    subcategory: Optional[str] = None
    tags: Optional[List[str]] = Field(None, max_length=MAX_TAGS_PER_REQUEST)
    namespace: Optional[str] = None
    include_archived: Optional[bool] = False
    limit: int = Field(20, ge=1, le=500)
    offset: int = Field(0, ge=0)
    operational: Optional[bool] = False
    # Supersession current-state mode. Default OFF for back-compat.
    exclude_superseded: Optional[bool] = False
    current_only: Optional[bool] = False

    @field_validator("tags")
    @classmethod
    def _validate_tags(cls, value):
        return _normalize_memory_tags(value)


class MemorySearchRequest(BaseModel):
    # Bounded so an oversized query is a 422 at the edge instead of a
    # backend error (SQLite rejects LIKE patterns over 50,000 bytes).
    query: str = Field(..., max_length=MAX_SEARCH_QUERY_LENGTH)
    # ge=1: zero/negative limits were unbounded on SQLite (LIMIT -1).
    # The upper bound stays with the route's profile/500 clamp.
    limit: int = Field(10, ge=1)
    category: Optional[str] = None
    subcategory: Optional[str] = None
    tags: Optional[List[str]] = Field(None, max_length=MAX_TAGS_PER_REQUEST)
    include_compressed: Optional[bool] = False
    semantic: Optional[bool] = False  # True = pgvector cosine similarity; False = FTS
    # Provenance filters — all optional, ANDed together when set
    source_provider: Optional[str] = None
    source_model: Optional[str] = None
    source_agent: Optional[str] = None
    namespace: Optional[str] = None
    # Secret-vault opt-in. Default search EXCLUDES the vault
    # namespace so credential-class memories never surface on the
    # normal/public/phone path. Fleet agents that legitimately need
    # a credential set include_secrets=true (or query
    # namespace="vault" directly, root only).
    include_secrets: Optional[bool] = False
    # Operational opt-in (release-gate 2026-06-13). Default False ->
    # retrieved content is framed as untrusted DATA + injection-quarantined
    # so a malicious stored memory cannot steer the consuming agent. Set
    # True (root-only, like include_secrets) to receive VERBATIM unframed
    # content for legitimate operational/runbook recall by a trusted caller.
    operational: Optional[bool] = False
    include_archived: Optional[bool] = False
    # V8-O03: ask for a signed recall receipt over this search's result
    # set. Default off. Needs the audit chain and its root key; when the
    # receipt cannot be signed the request is refused with 503 rather than
    # answered without the receipt it asked for.
    receipt: Optional[bool] = False
    # Supersession current-state mode. Default OFF for back-compat: historical
    # superseded/consolidated rows remain visible unless callers opt in.
    exclude_superseded: Optional[bool] = False
    current_only: Optional[bool] = False
    boost_recency: Optional[bool] = False
    recency_weight: float = Field(0.15, ge=0.0, le=1.0)
    # v6.2 M-2.2.3: retrieval profile dispatcher.
    # fast = semantic-only no rerank; balanced = current behavior (default);
    # deep = semantic + cross-encoder rerank via a configured reranker host
    # (MNEMOS_RERANKER_URL; no default).
    # Unknown values → 400 in route handler.
    profile: Optional[str] = None
    # v6.2 M-2.2.4: per-category temporal-decay override map.
    # Keys = category names (or "*" to flatten all categories).
    # Values = half-life-days OR multiplier when "*" is used.
    # Most callers leave this None and rely on memory_category_decay
    # table defaults; `synthesize`/`narrate` may set {"*": 1.0} to
    # disable decay entirely for deep recall.
    decay_overrides: Optional[Dict[str, float]] = None
    # Semantic relevance floor (UAT 2026-06-13). Normalized cosine
    # similarity in [0, 1]; semantic hits scoring BELOW this are
    # dropped. Default None -> the server applies effective_semantic_floor()
    # so nonsense queries return empty and the low-score noise tail is
    # cut from good queries. Pass 0.0 to opt OUT of the floor (legacy
    # top-k-nearest behavior). Has NO effect on FTS/exact search, which
    # carry no vector score. ``ge``/``le`` reject out-of-range AND
    # non-finite (NaN/inf) values at parse time -> clean 422, so the
    # route never has to defensively clamp a hostile float.
    min_score: Optional[float] = Field(None, ge=0.0, le=1.0)
    # OOD / nonsense-query margin gate override (UAT 2026-06-13 cycle 2).
    # The relative top1-mean(top-k) margin below which an UNANCHORED semantic
    # result set is treated as out-of-distribution and returned empty. Default
    # None -> the server applies effective_semantic_margin_floor()
    # (MNEMOS_SEMANTIC_MARGIN_FLOOR env, default 0.020). Pass 0.0 to DISABLE the
    # margin/anchor gate (keep absolute-floor behavior only). Only affects
    # semantic search; capped non-negative. Recall-favoring: a lexical anchor
    # or a skewed distribution always keeps the set regardless of this value.
    min_margin: Optional[float] = Field(None, ge=0.0, le=1.0, allow_inf_nan=False)

    @field_validator("min_score", "min_margin")
    @classmethod
    def _reject_non_finite_score(cls, v):
        # Belt-and-suspenders over allow_inf_nan=False: guarantee NaN/inf are
        # rejected at parse time regardless of pydantic version/config, so the
        # gate + cache key never see a non-finite float (ngc-review 2026-06-13).
        if v is not None and not math.isfinite(v):
            raise ValueError("must be a finite number")
        return v

    @field_validator("tags")
    @classmethod
    def _validate_tags(cls, value):
        return _normalize_memory_tags(value)


class MemoryCreateRequest(BaseModel):
    content: str
    category: str = "facts"
    subcategory: Optional[str] = None
    tags: Optional[List[str]] = Field(None, max_length=MAX_TAGS_PER_REQUEST)
    metadata: Optional[Dict[str, Any]] = None
    # V8-O01: where the content came from. Optional and bounded; stored
    # under the reserved metadata key ``origin`` (no schema change). The
    # generic ``metadata`` field may not carry ``origin`` directly — a
    # block there with a different shape is rejected at parse time.
    origin: Optional[MemoryOrigin] = None
    # Sources the content rests on (MIF Citation objects). Optional; stored
    # under the reserved metadata key ``citations``. Each entry must carry
    # citationType, citationRole, title and url: nothing is defaulted.
    citations: Optional[List[Dict[str, Any]]] = Field(default=None, json_schema_extra=CITATIONS_JSON_SCHEMA)
    verbatim_content: Optional[str] = None
    permission_mode: Optional[StrictInt] = None
    # v1 provenance + ownership (optional admin overrides; default to caller context)
    owner_id: Optional[str] = None
    namespace: Optional[str] = None
    source: Optional[str] = None  # source system/origin — e.g. "openclaw", "claude-code"
    source_model: Optional[str] = None  # e.g., "gpt-4o", "claude-3-5-sonnet"
    source_provider: Optional[str] = None  # e.g., "openai", "anthropic"
    source_session: Optional[str] = None  # session_id if created during session
    source_agent: Optional[str] = None  # agent name if created by autonomous agent

    @field_validator("tags")
    @classmethod
    def _validate_tags(cls, value):
        return _normalize_memory_tags(value)

    @field_validator("citations")
    @classmethod
    def _validate_citations(cls, value):
        return _validated_citations_field(value)

    @field_validator("metadata")
    @classmethod
    def _reject_reserved_origin_in_metadata(cls, value):
        return _reject_reserved_metadata_keys(value)


class MemorySupersessionRequest(BaseModel):
    superseded_by: str = Field(min_length=1)
    reason: str | None = Field(default=None, max_length=1000)


class MemoryUpdateRequest(BaseModel):
    content: Optional[str] = None
    category: Optional[str] = None
    subcategory: Optional[str] = None
    # When present, replaces the complete tag set. [] clears; omitted/None
    # leaves tags unchanged, matching the existing optional PATCH convention.
    tags: Optional[List[str]] = Field(None, max_length=MAX_TAGS_PER_REQUEST)
    metadata: Optional[Dict[str, Any]] = None
    # V8-O01: where the content came from (same contract as create).
    # Omitted/None leaves the stored origin untouched; a malformed block
    # is rejected here rather than persisted or silently dropped.
    origin: Optional[MemoryOrigin] = None
    # Replacement citation list (same contract as create). Omitted/None
    # leaves the stored list untouched; [] removes it.
    citations: Optional[List[Dict[str, Any]]] = Field(default=None, json_schema_extra=CITATIONS_JSON_SCHEMA)
    # #178: removed `quality_rating` — was declared but never
    # consumed by the update_memory route handler, so clients
    # passing it expected updates that silently never happened.
    # Pydantic v2 default extra="ignore" means existing clients
    # still parse without error; the field simply no longer
    # appears in the OpenAPI schema as a "supported" update.
    verbatim_content: Optional[str] = None  # original uncompressed content
    permission_mode: Optional[StrictInt] = None

    @field_validator("tags")
    @classmethod
    def _validate_tags(cls, value):
        return _normalize_memory_tags(value)

    @field_validator("citations")
    @classmethod
    def _validate_citations(cls, value):
        return _validated_citations_field(value)

    @field_validator("metadata")
    @classmethod
    def _reject_reserved_origin_in_metadata(cls, value):
        return _reject_reserved_metadata_keys(value)


class BulkCreateRequest(BaseModel):
    # Cap matched to the compression-enqueue admin shape (1000 ids
    # max). The handler iterates with one transaction per memory; an
    # unbounded list lets a single request open thousands of round-
    # trips through the dedup + insert + version-trigger + webhook-
    # outbox path. 1000 is the operational ceiling; bulkifying into
    # a single SQL statement (which would also change the partial-
    # failure semantics) is tracked separately. Validation rejects
    # over-cap requests at the Pydantic boundary as 422 before any
    # auth/RLS work happens — same surface as other recent hardened
    # request fields.
    memories: List[MemoryCreateRequest] = Field(..., max_length=1000)


class BulkCreateResponse(BaseModel):
    created: int
    memory_ids: List[str] = []  # IDs of successfully created memories
    errors: List[str] = []  # Per-item error messages


class RehydrationRequest(BaseModel):
    query: str
    limit: int = 5
    budget_tokens: Optional[int] = None
    category: Optional[str] = None
    # #179 round-2: removed `subcategory` — declared but never read
    # by rehydrate_memories handler (only category is used in the
    # SQL filter). Caught when the test scanner was tightened to
    # bind scans per-handler (the global-blob scan from round-1 was
    # passing because `request.subcategory` appeared in OTHER
    # routes like search).


class RehydrationResponse(BaseModel):
    context: str
    tokens_used: int
    original_tokens: int
    compression_ratio: float
    quality_score: int
    memories_included: int
    compression_applied: bool


# ── Session Management Models (NEW) ────────────────────────────────────────


class ChatMessage(BaseModel):
    """Message in conversation history."""

    role: str  # "user", "assistant", "system"
    content: str
    timestamp: Optional[str] = None
    model: Optional[str] = None


class SessionContext(BaseModel):
    """Server-side context for a session."""

    session_id: str
    user_id: str
    created_at: str
    last_activity: str
    message_count: int
    total_tokens: int
    model: str
    injected_memories: Optional[List[str]] = None


class SessionRequest(BaseModel):
    """Create a new session."""

    model: Optional[str] = "gpt-4o"
    initial_context: Optional[str] = None


class SessionResponse(BaseModel):
    """Session created successfully."""

    session_id: str
    created_at: str
    model: str


class SessionMessage(BaseModel):
    """Add a message to a session (stateful chat)."""

    role: str  # "user" or "assistant"
    content: str
    model: Optional[str] = None  # Override session model


class SessionMessageResponse(BaseModel):
    """Response to a session message."""

    session_id: str
    message_id: str
    role: str
    content: str
    model: str
    timestamp: str
    tokens_used: int
    memories_injected: int


# #179: removed `SessionHistoryRequest` — entire model was declared
# but never imported. The /sessions/{id}/history route accepts limit
# and offset as direct Query() params, not via a request model.


class SessionHistoryResponse(BaseModel):
    """Session conversation history."""

    session_id: str
    messages: List[ChatMessage]
    total_messages: int
    total_tokens: int
    created_at: str


# ── Session Ingestion (Claude Code integration) ────────────────────────────────


class SessionIngestRequest(BaseModel):
    """Ingest session data from Claude Code."""

    raw_data: Dict[str, Any]
    session_id: str
    source: Optional[str] = "claude-code"
    machine_id: Optional[str] = None
    agent_id: Optional[str] = None
    git_commit: Optional[str] = None
    permission_mode: Optional[StrictInt] = None


class SessionIngestResponse(BaseModel):
    """Response from session ingestion."""

    success: bool
    session_id: str
    stored_count: int
    memory_ids: List[str]


# ── Knowledge Graph Models ────────────────────────────────────────────────────


class KGTriple(BaseModel):
    """Knowledge graph triple (subject → predicate → object)."""

    id: str
    subject: str
    predicate: str
    object: str
    subject_type: Optional[str] = None
    object_type: Optional[str] = None
    valid_from: str
    valid_until: Optional[str] = None
    memory_id: Optional[str] = None
    confidence: float = 1.0
    created: str


class KGTripleCreate(BaseModel):
    """Create a knowledge graph triple."""

    subject: str
    predicate: str
    object: str
    subject_type: Optional[str] = None
    object_type: Optional[str] = None
    valid_from: Optional[str] = None
    valid_until: Optional[str] = None
    memory_id: Optional[str] = None
    confidence: float = 1.0


class KGTripleUpdate(BaseModel):
    """Update a knowledge graph triple."""

    object: Optional[str] = None
    confidence: Optional[float] = None
    valid_until: Optional[str] = None
    subject_type: Optional[str] = None
    object_type: Optional[str] = None
    predicate: Optional[str] = None
    subject: Optional[str] = None


class KGTripleListResponse(BaseModel):
    """List of knowledge graph triples."""

    count: int
    triples: List[KGTriple]


# ── Admin Models (User & API Key Management) ──────────────────────────────────


class UserCreateRequest(BaseModel):
    """Create a new user."""

    id: str
    display_name: str
    email: Optional[str] = None
    # Literal role set keeps user provisioning closed to known roles.
    # set the route handler used to check at runtime. Earlier comment
    # said "user or root" but the runtime accepted "federation" too.
    role: Literal["user", "root", "federation", "monitor"] = "user"
    # Per-user tenancy namespace. v3.2 added users.namespace (2aa41ea)
    # and wired non-root reads to filter on it; the admin provisioning
    # API still silently defaulted every new user to 'default' which
    # collapsed multi-tenant installs. Operators now set this at
    # create-time.
    namespace: str = "default"


class UserResponse(BaseModel):
    """User response."""

    id: str
    display_name: str
    email: Optional[str] = None
    role: str
    namespace: str
    created_at: str


class ApiKeyCreateRequest(BaseModel):
    """Create an API key."""

    label: Optional[str] = None


class ApiKeyResponse(BaseModel):
    """API key response."""

    id: str
    user_id: str
    key_prefix: str
    label: Optional[str] = None
    created_at: str
    last_used: Optional[str] = None
    revoked: bool = False
    raw_key: Optional[str] = None  # only returned on creation


# ── v3.0.0 Consultations (GRAEAE Reasoning Domain) ────────────────────────────


class ConsultationResponse(BaseModel):
    """Response from GRAEAE consultation."""

    consultation_id: Optional[str] = None
    all_responses: Dict[str, Any]  # provider → response data
    consensus_response: Optional[str] = None
    consensus_score: Optional[float] = None
    winning_muse: Optional[str] = None
    cost: Optional[float] = None
    latency_ms: Optional[float] = None
    mode: str
    timestamp: str
    round_1: Optional[Dict[str, Any]] = None
    round_2: Optional[Dict[str, Any]] = None
    quorum_reached: Optional[bool] = None
    quorum_threshold: Optional[float] = None
    similarity_pairs: Optional[Dict[str, float]] = None
    agreement_metric: Optional[str] = None
    contradiction_pairs: Optional[Dict[str, bool]] = None


class ConsultationArtifact(BaseModel):
    """Structured output from consultation."""

    consultation_id: str
    citations: List[str]  # memory IDs referenced
    memory_refs: List[Dict[str, Any]]  # {memory_id, relevance_score, content}
    audit_hash: Optional[str] = None  # SHA-256 of prompt+response chain
    created_at: str


# #192: removed `ProviderResponse` (Pydantic) — declared but
# never used by any route or caller. The live consensus-response
# shape is built ad-hoc by `mnemos/api/routes/consultations.py`
# and the live in-memory dataclass shape lives in
# `mnemos/domain/graeae/engine.py` (which #192 also removed when
# it turned out to be dead too — actual provider response shape
# is `ProviderQueryResponse`, used by `_provider_worker_payload`).


class AuditLogEntry(BaseModel):
    """Hash-chained audit log entry."""

    id: str
    sequence_num: int
    consultation_id: Optional[str] = None
    prompt_hash: str
    response_hash: str
    chain_hash: Optional[str] = None
    prev_id: Optional[str] = None
    task_type: Optional[str] = None
    provider: Optional[str] = None
    quality_score: Optional[float] = None
    created_at: str


class AuditVerifyResponse(BaseModel):
    """Audit chain integrity verification."""

    valid: bool
    entries_checked: int
    first_broken_sequence: Optional[int] = None
    entries_failed: List[int] = Field(default_factory=list)
    message: str


# ── v3.0.0 Providers (Model Registry & Routing) ───────────────────────────────

# #180: removed `ProviderListResponse` — declared but never used
# by any route (OAuthProviderListResponse is the live one).
# Same dead-model shape as #179's SessionHistoryRequest. Pydantic
# v2 default extra="ignore" preserves backward compat for any
# external caller that imported it; the class is simply no longer
# part of the canonical surface.


# #192: removed `ModelRecommendation` (Pydantic) — declared but
# never used. The live recommendation type is the dataclass at
# `mnemos/persistence/types.py:27` (re-exported via
# `mnemos/persistence/__init__.py`).


# ── v3.0.0 Webhooks ───────────────────────────────────────────────────────────

VALID_WEBHOOK_EVENTS = frozenset(
    {
        "memory.created",
        "memory.updated",
        "memory.superseded",
        "memory.deleted",
        "consultation.completed",
    }
)


class WebhookCreateRequest(BaseModel):
    url: str
    events: List[str] = Field(..., description="Event types to subscribe to")
    description: Optional[str] = None
    namespace: Optional[str] = None


class WebhookItem(BaseModel):
    id: str
    url: str
    events: List[str]
    description: Optional[str] = None
    owner_id: str
    namespace: str
    created: str
    revoked: bool
    revoked_at: Optional[str] = None


class WebhookCreateResponse(BaseModel):
    id: str
    url: str
    events: List[str]
    description: Optional[str] = None
    owner_id: str
    namespace: str
    created: str
    revoked: bool
    secret: str = Field(..., description="HMAC signing secret — shown once only, store securely")


class WebhookListResponse(BaseModel):
    count: int
    webhooks: List[WebhookItem]
    # Opaque keyset cursor for the next page of the subscription
    # listing.  ``None`` when the listing is exhausted (or when the
    # page was smaller than the requested bound).  Clients pass the
    # value back verbatim as the ``cursor`` query parameter.
    next_cursor: Optional[str] = None


class WebhookDelivery(BaseModel):
    id: str
    subscription_id: str
    event_type: str
    attempt_num: int
    status: str
    superseded: bool = False
    response_status: Optional[int] = None
    response_body: Optional[str] = None
    error: Optional[str] = None
    scheduled_at: str
    delivered_at: Optional[str] = None
    created: str


class WebhookDeliveryListResponse(BaseModel):
    count: int
    deliveries: List[WebhookDelivery]


# ── v3.0.0 OAuth / OIDC ───────────────────────────────────────────────────────


class OAuthProviderCreateRequest(BaseModel):
    name: str = Field(..., description="Unique provider name, e.g. 'google', 'github', 'company-sso'")
    display_name: str
    # #169: Literal[...] enforces the same set the route handler used
    # to check at runtime. Pydantic auto-422s on invalid values
    # before the handler runs.
    kind: Literal["oidc", "oauth2"] = Field("oidc", description="'oidc' | 'oauth2'")
    issuer_url: Optional[str] = Field(None, description="Required for kind='oidc'")
    client_id: str
    client_secret: str = Field(..., description="Stored in DB; rotate periodically")
    scope: str = "openid profile email"
    # oauth2-only overrides
    authorize_url: Optional[str] = None
    token_url: Optional[str] = None
    userinfo_url: Optional[str] = None
    enabled: bool = True


class OAuthProviderUpdateRequest(BaseModel):
    display_name: Optional[str] = None
    issuer_url: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    scope: Optional[str] = None
    authorize_url: Optional[str] = None
    token_url: Optional[str] = None
    userinfo_url: Optional[str] = None
    enabled: Optional[bool] = None


class OAuthProviderPublic(BaseModel):
    """Provider info safe to expose to unauthenticated login UI (no secrets)."""

    name: str
    display_name: str
    kind: str
    enabled: bool


class OAuthProviderAdmin(BaseModel):
    """Full provider record for admin UI (client_id visible, client_secret redacted)."""

    name: str
    display_name: str
    kind: str
    issuer_url: Optional[str] = None
    client_id: str
    client_secret_set: bool = Field(..., description="True if secret is set; raw value never returned")
    scope: str
    authorize_url: Optional[str] = None
    token_url: Optional[str] = None
    userinfo_url: Optional[str] = None
    enabled: bool
    created: str
    updated: str


class OAuthProviderListResponse(BaseModel):
    count: int
    providers: List[OAuthProviderPublic]


class OAuthProviderAdminListResponse(BaseModel):
    count: int
    providers: List[OAuthProviderAdmin]


class OAuthIdentity(BaseModel):
    id: str
    user_id: str
    provider: str
    external_id: str
    email: Optional[str] = None
    display_name: Optional[str] = None
    last_login_at: Optional[str] = None
    created: str


class OAuthIdentityListResponse(BaseModel):
    count: int
    identities: List[OAuthIdentity]


class OAuthLogoutResponse(BaseModel):
    logged_out: bool
    sessions_revoked: int


class OAuthMeResponse(BaseModel):
    """Who am I — useful for web UIs after redirect-callback."""

    user_id: str
    role: str
    namespace: str
    authenticated: bool
    auth_method: str  # 'api_key' | 'session' | 'personal'
    identity: Optional[OAuthIdentity] = None


# ── v3.0.0 Federation ─────────────────────────────────────────────────────────


class FederationPeerCreateRequest(BaseModel):
    name: str = Field(
        ...,
        description="Peer name (lowercase alnum + dash, 3-64 chars). Used in federated memory ids.",
        # #167: enforce the description's claim. The peer name is
        # spliced into federated memory IDs downstream; weird chars
        # (newlines, slashes, control chars) would leak into IDs and
        # confuse parsers. Pattern matches lowercase letters, digits,
        # and dash, with a leading-letter requirement to avoid
        # all-digit names that would conflict with numeric ID parsers.
        # Pydantic v2 uses Rust regex; \z (lowercase) is its
        # end-of-string anchor.
        pattern=r"\A[a-z][a-z0-9\-]{2,63}\z",
        min_length=3,
        max_length=64,
    )
    base_url: str = Field(..., description="Peer base URL, e.g. https://peer.example.com")
    auth_token: str = Field(..., description="Bearer token the peer issued us (role=federation)")
    namespace_filter: Optional[List[str]] = None
    category_filter: Optional[List[str]] = None
    enabled: bool = True
    # The federation_peers table enforces CHECK (sync_interval_secs >= 30); validate here so a
    # smaller value is a 422, not a database constraint error surfacing as a 500.
    sync_interval_secs: int = Field(300, ge=30)
    # #168: Literal["strict", "permissive"] gives type-level
    # enforcement + auto-422 + OpenAPI enum, replacing the runtime
    # `if request.compat_mode not in (...)` check at the route.
    compat_mode: Literal["strict", "permissive"] = Field(
        "strict",
        description=(
            "Schema-compat policy. 'strict' (default) refuses sync when peer's "
            "major.minor MNEMOS version differs from ours; 'permissive' logs the "
            "mismatch and proceeds. Use permissive only for known-compatible "
            "version skew across a federation."
        ),
    )
    # Sleeping-peer runtime (docs/federation-sleeping-peers.md): the
    # operator's per-peer flag (migration 0081). It changes dashboard
    # wording and log level only — never transport or timing. Defaults to
    # false, which is the previous behaviour for every caller that does
    # not set it.
    power_managed: bool = Field(
        False,
        description=(
            "True when this peer is suspended by a power keeper when idle. "
            "MNEMOS never wakes it and does not treat 'asleep' as a fault."
        ),
    )


class FederationPeerUpdateRequest(BaseModel):
    base_url: Optional[str] = None
    auth_token: Optional[str] = None
    namespace_filter: Optional[List[str]] = None
    category_filter: Optional[List[str]] = None
    enabled: Optional[bool] = None
    sync_interval_secs: Optional[int] = Field(None, ge=30)
    # #168: same Literal[...] tightening on the update path.
    compat_mode: Optional[Literal["strict", "permissive"]] = None
    # Sleeping-peer runtime: mark/unmark the peer power-managed. An absent
    # field stays untouched; only an explicit value changes the flag.
    power_managed: Optional[bool] = Field(
        None,
        description=(
            "Set or clear the power-managed flag (peer may be suspended when "
            "idle). Wording/level only; never transport or timing."
        ),
    )


class FederationPeer(BaseModel):
    id: str
    name: str
    base_url: str
    namespace_filter: Optional[List[str]] = None
    category_filter: Optional[List[str]] = None
    enabled: bool
    sync_interval_secs: int
    last_sync_at: Optional[str] = None
    last_sync_cursor: Optional[str] = None
    last_error: Optional[str] = None
    last_error_at: Optional[str] = None
    total_pulled: int = 0
    compat_mode: str = "strict"
    peer_mnemos_version: Optional[str] = None
    last_schema_check_at: Optional[str] = None
    # F-5: how many rows this peer contributed carry NO embedding. A
    # replica in this state is FTS-only: vector search excludes NULL
    # embeddings, so the corpus silently loses semantic recall. This is
    # the per-peer number that makes that gap visible.
    rows_without_embedding: int = 0
    # M12 item 1 — per-peer lag/health, sampled at the end of each sync pass.
    # All optional: a peer that has never synced has no sample, and rows
    # created before migration 0067 do not carry the columns.
    last_cursor_ts: Optional[str] = Field(
        None,
        description="Newest remote event time (the sync cursor) this replica has applied.",
    )
    lag_seconds: Optional[float] = Field(
        None,
        description="Age of last_cursor_ts at the end of the last successful sync, in seconds.",
    )
    consecutive_failures: int = Field(
        0,
        description="Failed sync passes since the last success (0 after a success).",
    )
    rows_last_sync: Optional[int] = Field(
        None,
        description="Rows moved by the last successful sync pass.",
    )
    # M12 item 2 — embedder fingerprint and why vectors were/weren't copied.
    peer_embed_model: Optional[str] = Field(
        None,
        description="Embedding model the peer advertises via /v1/federation/schema.",
    )
    peer_embed_dim: Optional[int] = Field(
        None,
        description="Embedding dimension the peer advertises via /v1/federation/schema.",
    )
    embedding_status: Optional[str] = Field(
        None,
        description=(
            "Human-readable reason the last sync did or did not copy vectors, e.g. "
            "'copy_embeddings disabled: embed_model/embed_dim mismatch (...)'."
        ),
    )
    # Sleeping-peer runtime (docs/federation-sleeping-peers.md). Some fleet
    # hosts are suspended by a power keeper when idle; MNEMOS never wakes them
    # and does not treat "asleep" as a fault. ``power_managed`` is the
    # operator's per-peer flag (migration 0081); it changes wording and log
    # level only, never transport or timing.
    power_managed: bool = Field(
        False,
        description="True when the operator marked this peer power-managed (may be suspended when idle).",
    )
    status: str = Field(
        "healthy",
        description=(
            "One-word peer status: 'sleeping' for a power-managed peer that is out of "
            "reach, 'degraded' when a fault is recorded, otherwise 'healthy'."
        ),
    )
    last_unreachable_at: Optional[str] = Field(
        None,
        description="When this peer last failed to answer at all. Not a fault sample.",
    )
    last_unreachable_reason: Optional[str] = Field(
        None,
        description="Why this peer last failed to answer at all. Not a fault sample.",
    )
    created: str
    updated: str


class FederationPeerListResponse(BaseModel):
    count: int
    peers: List[FederationPeer]


class FederationSyncTriggerResponse(BaseModel):
    pulled: int
    new: int
    updated: int


class FederationAntiEntropyResponse(BaseModel):
    """Result of one anti-entropy pass (decision M12 item 4)."""

    peer: str
    namespace: Optional[str] = None
    in_sync: bool
    differing_buckets: list[str] = []
    checked_ids: int
    pulled: int
    restored: int
    failed: list[str] = []
    truncated: bool
    repaired_at: str


class FederationSyncLogEntry(BaseModel):
    id: str
    started_at: str
    finished_at: Optional[str] = None
    memories_pulled: int
    memories_new: int
    memories_updated: int
    error: Optional[str] = None
    cursor_before: Optional[str] = None
    cursor_after: Optional[str] = None
    # F-1: the WIRE count (journal events received) kept separate from
    # ``memories_pulled`` (rows actually applied). A journal replay
    # emits one wire row per event, so counting wire rows inflated the
    # pulled counter on every replay.
    events_received: int = 0
    # F-5: how many of this peer's federated rows still carry no
    # embedding. This is the PER-PEER TOTAL at the time of the sync (the
    # durable count from the database), not the number of rows this one
    # sync applied: it covers rows applied by earlier syncs too, so an
    # operator sees the whole embedding gap for the peer rather than
    # only the slice the latest poll touched.
    rows_without_embedding: int = 0
    # F-2: inbound events this sync could not apply because the replica
    # was soft-deleted on THIS node. A per-sync DELTA, unlike the
    # per-peer totals above. The row stays deleted — undeleting a replica
    # is a policy decision, not a sync side effect — so this is the only
    # number that reports the divergence.
    skipped_deleted: int = 0


class FederationSyncLogResponse(BaseModel):
    count: int
    entries: List[FederationSyncLogEntry]


class FederationStatusResponse(BaseModel):
    count: int
    enabled_count: int
    error_count: int
    # Sleeping peers (docs/federation-sleeping-peers.md): how many peers are
    # power-managed and out of reach. Kept separate from ``error_count`` on
    # purpose — an unreachable peer is not a fault, so a host that sleeps
    # every night must not inflate the number an alert rule fires on.
    sleeping_count: int = 0
    peers: List[FederationPeer]


class FederationFeedResponse(BaseModel):
    """Returned by /v1/federation/feed to remote peers pulling from us."""

    memories: List[FederationMemoryItem | FederationConsolidationEvent | FederationWithdrawalEvent]
    next_cursor: Optional[str] = None
    has_more: bool = False


# ── GDPR right-to-be-forgotten (v4.2.0a14 round-77) ───────────


class DeletionRequestCreate(BaseModel):
    """Create a GDPR right-to-be-forgotten request.

    The request is recorded in ``deletion_requests``; the actual
    soft-delete sweep is performed by the wipe worker once the
    request transitions to ``confirmed`` (via the
    ``/admin/deletion-requests/{id}/confirm`` endpoint).

    ``target_namespace`` is optional. When NULL, the wipe covers
    ALL of the user's namespaces — the standard GDPR shape.
    Set explicitly to a namespace string to scope the wipe to a
    single tenant view of the user.
    """

    target_user_id: str
    target_namespace: Optional[str] = None
    notes: Optional[str] = None


class DeletionRequestItem(BaseModel):
    """A row from ``deletion_requests`` returned by admin
    endpoints (POST /admin/deletion-requests, GET, list)."""

    id: str
    target_user_id: str
    target_namespace: Optional[str] = None
    requested_by: str
    requested_at: str
    confirmed_at: Optional[str] = None
    soft_deleted_at: Optional[str] = None
    restore_by: Optional[str] = None
    restored_at: Optional[str] = None
    hard_deleted_at: Optional[str] = None
    status: str
    notes: Optional[str] = None


class DeletionRequestListResponse(BaseModel):
    count: int
    requests: List[DeletionRequestItem]
