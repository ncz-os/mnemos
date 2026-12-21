"""PINAKES tiered, token-budgeted read of compiled records (V8-P04).

One read verb serves compiled knowledge at three tiers under a
caller-supplied token budget (``docs/PINAKES.md`` roadmap;
``docs/ID_EGO_ARCHITECTURE.md`` sections 3 and 10 — the tiered and
token-budgeted read):

* **tier 0 — index.** Titles and ids only: the record's slug, its subject
  (or slug when no subject is stored) and its revision. No gist, no claim
  text, no body.
* **tier 1 — summaries.** Tier 0 plus the one-line gist of each record.
* **tier 2 — full cited records.** Tier 1 plus the record body, the cited
  claims (text plus their source memory ids) and the provenance rows — the
  cited record a verifier can check.

The response states which tier was served, the tokens used against the
budget, and which items were cut:

* the highest tier that fits is the tier served. At tiers 1 and 2 every
  record is served whole or not at all: a record whose gist or full form
  does not fit the remaining budget is cut, never clipped, and the cut
  list names it with its slug.
* an index entry that does not fit is cut too — the index is served only
  for the prefix that fits, and every cut entry is named, so nothing is
  presented as the whole corpus when the budget stopped it.
* when even one index entry does not fit, the served tier is 0 with the
  index empty and that entry reported cut.
* an empty corpus is served as an empty result, never an error.

The budget is counted by a deterministic, engine-neutral estimator
(:mod:`mnemos.core.tokens`): the same rows and the same budget always
produce the same served tier and the same cut list on every engine MNEMOS
ships. Records are read through the compiled-record ABC
(``require_pinakes_records``), which every shipped engine advertises, so
the verb is served everywhere and answers the usual capability error on a
backend that does not advertise it.

Visibility and namespace rules are the existing read paths' rules
(:func:`resolve_read_scope`): a non-root principal may read only its own
namespace, a root principal may read any, and a caller with no principal
names none — the verb refuses rather than widening the read.

Provenance is gated the same way the export gate gates it: a record whose
provenance carries a source with a ``vault_state`` other than ``open`` or
``clean`` (:data:`OPEN_VAULT_STATES`) is not served by a tiered read either,
matching the export ``source_vaulted`` redaction.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from mnemos.core.auth_context import UserContext
from mnemos.core.tokens import estimate_tokens

#: The tier labels, in ascending detail. One tuple serves the resolver,
#: the reader and the transports, so the two cannot drift.
READ_TIERS: tuple[int, ...] = (0, 1, 2)

#: Default token budget when a caller supplies none. Small on purpose: the
#: caller that wants more names more.
DEFAULT_TOKEN_BUDGET = 2000

#: Widest token budget the verb accepts. A budget above this is refused
#: rather than honoured, so one caller cannot pin an unbounded read.
MAX_TOKEN_BUDGET = 200_000

#: Widest record window one read may page through. ``limit`` is a bound,
#: never a promise that the corpus was read whole.
MAX_RECORDS_PER_READ = 200

#: The lifecycle states a record may be served in. ``candidate`` has not
#: been attested through the review lifecycle yet and ``quarantined`` is a
#: "do not serve" marker, so neither is served by this read; a caller that
#: wants one names it through ``state`` on the storage layer directly.
SERVABLE_STATES: frozenset[str] = frozenset({"compiled", "verified", "published"})

#: The source ``vault_state`` values that pass the provenance gate. Anything
#: else — ``sealed``, ``quarantined``, a value this module does not know, or a
#: value that is not text — keeps the record out of a served read. This is the
#: one definition of the set (``mnemos.domain.pinakes.agent_pack`` imports it),
#: so a record redacted on export can never be served live instead.
OPEN_VAULT_STATES: frozenset[str] = frozenset({"open", "clean"})

#: Cut reason codes. ``budget`` is the only one this read produces today;
#: the field exists so a future reason (a stale record, a refused claim)
#: arrives without a response-shape change.
_CUT_REASON_BUDGET = "budget"


def resolve_read_scope(namespace: str | None, user: UserContext | None) -> str:
    """Resolve the one corpus namespace a tiered read may serve.

    The same fence the existing read paths apply
    (:func:`mnemos.mcp.tools.memory._explicit_namespace`): a named namespace
    is accepted only when the caller is root (any namespace) or names its
    own namespace; a caller with no principal attached may name none. When
    no namespace is named the caller's own namespace is read; a caller with
    no principal names no corpus and the read is refused — there is no
    identity to compare against, so there is no safe scope.

    Returns the resolved namespace string; raises ``ValueError`` on a
    malformed name and ``PermissionError`` when no scope can be resolved.
    The transports map both onto their existing no-leak error shapes.
    """
    if namespace is not None:
        if not isinstance(namespace, str) or not namespace.strip():
            raise ValueError("namespace must be a non-empty string")
        resolved = namespace.strip()
        if len(resolved) > 128:
            raise ValueError("namespace must be at most 128 characters")
        if user is None:
            raise PermissionError(
                "namespace is outside the caller's scope: no principal is "
                "attached to this transport, so no namespace can be named"
            )
        if user.role != "root" and resolved != user.namespace:
            raise PermissionError(
                f"namespace is outside the caller's scope: only {user.namespace!r} is readable on this principal"
            )
        return resolved
    if user is not None:
        own = user.namespace
        if isinstance(own, str) and own.strip():
            return own.strip()
    raise PermissionError("a corpus namespace is required: this caller has no namespace of its own to read")


def _bound_budget(budget: object) -> int:
    if isinstance(budget, bool) or not isinstance(budget, int):
        raise ValueError("budget must be an integer")
    if budget < 1:
        raise ValueError("budget must be at least 1 token")
    if budget > MAX_TOKEN_BUDGET:
        raise ValueError(f"budget must be at most {MAX_TOKEN_BUDGET} tokens")
    return budget


def _bound_limit(limit: object) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("limit must be an integer")
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if limit > MAX_RECORDS_PER_READ:
        raise ValueError(f"limit must be at most {MAX_RECORDS_PER_READ}")
    return limit


def _bound_state(state: object) -> str | None:
    if state is None:
        return None
    if not isinstance(state, str):
        raise ValueError("state must be a string")
    normalized = state.strip().lower()
    if normalized not in SERVABLE_STATES:
        raise ValueError(f"state must be one of {sorted(SERVABLE_STATES)}")
    return normalized


def _bound_tier(tier: object) -> int | None:
    if tier is None:
        return None
    if isinstance(tier, bool) or not isinstance(tier, int) or tier not in READ_TIERS:
        raise ValueError(f"tier must be one of {list(READ_TIERS)}")
    return tier


def _column_text(value: Any) -> str | None:
    """Return a stored text column as text, or ``None`` when it is absent.

    A driver may hand a column back parsed or as a byte sequence; the read
    never serves a raw blob where it expects record text. An absent value
    (``None``) is ``None``. A value of a type this reader does not know is
    also ``None`` — the column is treated as absent rather than guessed at.

    A byte sequence that is not valid UTF-8 raises ``UnicodeDecodeError``
    (a subclass of ``ValueError``), which is caught here and the column is
    treated as absent (``None``), the same policy the persistence layer's
    own document decoder applies (``mnemos.persistence.pinakes_records.
    _decode_document``): a reader must never receive a raw blob where it
    expects record text, and one corrupted column in a large batch must
    not fail the whole read. ``UnicodeDecodeError`` is caught explicitly
    rather than through the broader ``ValueError`` so the decode failure is
    the only thing this handler absorbs; any other ``ValueError`` (a future
    logic error, say) is not silently swallowed.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return None
    return None


def _render(payload: Mapping[str, Any]) -> str:
    """Render one tier payload as the text its tokens are counted over.

    The wire form is the JSON of the payload; counting over the same
    serialization the caller receives keeps the estimate honest about what
    the response costs. The payloads are built from primitives only (see
    :func:`_index_entry`, :func:`_summary_entry`, :func:`_full_entry`), so
    no ``default`` hook is needed and a payload that cannot serialize is a
    defect that surfaces here rather than a silent ``str()`` fallback whose
    token cost would not match the wire form.
    """
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _index_entry(row: Mapping[str, Any]) -> dict[str, Any]:
    """Tier 0: the record's title, id and revision — nothing else."""
    slug = str(row.get("slug") or "")
    subject = _column_text(row.get("subject")) or slug
    return {
        "slug": slug,
        "title": subject,
        "revision": row.get("revision"),
    }


def _summary_entry(row: Mapping[str, Any]) -> dict[str, Any]:
    """Tier 1: the index entry plus the one-line gist."""
    entry = _index_entry(row)
    gist = _column_text(row.get("gist"))
    if gist is not None:
        entry["gist"] = gist
    return entry


def _full_entry(
    row: Mapping[str, Any],
    claims: Sequence[Mapping[str, Any]],
    sources: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Tier 2: the full cited record — body, claims, provenance.

    A claim or provenance entry that is not a mapping (a malformed row a
    driver handed back) is skipped rather than crashing the read: the
    record's other claims and its body still serve, and the malformed entry
    is simply not cited. The repository validates claim and provenance
    shape on write (``_validate_write_inputs``), so a non-mapping here is a
    storage defect this reader tolerates instead of propagating.
    """
    entry = _summary_entry(row)
    body = _column_text(row.get("body"))
    if body is not None:
        entry["body"] = body
    entry["claims"] = [
        {
            "claim_index": claim.get("claim_index"),
            "claim_text": _column_text(claim.get("claim_text")),
            "source_memory_ids": claim.get("source_memory_ids") or [],
        }
        for claim in claims
        if isinstance(claim, Mapping)
    ]
    entry["sources"] = [
        {
            "source_memory_id": source.get("source_memory_id"),
            "source_version": source.get("source_version"),
            "content_hash": source.get("content_hash"),
        }
        for source in sources
        if isinstance(source, Mapping)
    ]
    return entry


@dataclass(frozen=True)
class _Prepared:
    """One record read, with its three tier payloads pre-rendered."""

    row: Mapping[str, Any]
    index: dict[str, Any]
    summary: dict[str, Any]
    full: dict[str, Any]

    def payload(self, tier: int) -> dict[str, Any]:
        """The wire payload of this record at ``tier``.

        Only the three declared tiers are valid. A tier outside them is a
        caller defect and is refused here rather than silently served as
        some other tier — the loose ``tier <= 0`` form would have answered
        an out-of-range value with the index instead of failing.
        """
        if tier == 0:
            return self.index
        if tier == 1:
            return self.summary
        if tier == 2:
            return self.full
        raise ValueError(f"tier must be one of {list(READ_TIERS)}")

    def size(self, tier: int) -> int:
        """Tokens the tier-``tier`` payload of this record costs."""
        return estimate_tokens(_render(self.payload(tier)))


def _prepare(
    row: Mapping[str, Any], claims: Sequence[Mapping[str, Any]], sources: Sequence[Mapping[str, Any]]
) -> _Prepared:
    return _Prepared(
        row=row,
        index=_index_entry(row),
        summary=_summary_entry(row),
        full=_full_entry(row, claims, sources),
    )


def _state_served(row: Mapping[str, Any]) -> bool:
    state = row.get("state")
    if not isinstance(state, str):
        return False
    return state.strip().lower() in SERVABLE_STATES


def is_source_served(source: Mapping[str, Any] | None) -> bool:
    """True when one provenance row carries an open source vault state.

    A provenance row with no ``vault_state`` recorded is open. Any other
    value — ``sealed``, ``quarantined``, an unknown string, or a value that
    is not text — fails closed, the same way the export source gate reads it
    (``mnemos.domain.pinakes.agent_pack._gate_sources``), so a record whose
    provenance is not open is skipped by the live tiered read and by export
    identically rather than served by one and redacted by the other.
    """
    if source is None:
        return True
    vault_state = source.get("vault_state")
    if vault_state is None:
        return True
    if not isinstance(vault_state, str) or vault_state.strip().lower() not in OPEN_VAULT_STATES:
        return False
    return True


def sources_served(sources: Sequence[Mapping[str, Any]] | None) -> bool:
    """True when every provenance row of a record passes the source vault gate.

    The one predicate both the live tiered read and the export source gate
    consult, so the two can never drift: an open/clean record is served by
    both, a sealed one by neither.
    """
    return all(is_source_served(source) for source in (sources or ()))


def _result(
    namespace: str,
    budget: int,
    tier: int,
    items: list[dict[str, Any]],
    cut: list[dict[str, Any]],
    *,
    used: int,
    truncated: bool,
) -> dict[str, Any]:
    """Assemble one response document: tier served, tokens used, cuts named."""
    return {
        "namespace": namespace,
        "tier": tier,
        "budget": budget,
        "tokens_used": used,
        "items": items,
        "cut": cut,
        "truncated": truncated,
        "count": len(items),
    }


def _pack_tier(
    namespace: str,
    budget: int,
    tier: int,
    prepared: Sequence[_Prepared],
    *,
    truncated: bool,
) -> dict[str, Any]:
    """Pack records into one tier under the budget, cutting what does not fit.

    The single budgeting loop every tier goes through: records are served
    in corpus order while their whole payload fits the remaining budget;
    the first record that does not fit and every record after it are cut
    and named with the tier they were cut from. Nothing is clipped — a cut
    record is absent from ``items`` and present in ``cut``, so the caller
    always knows exactly what the budget dropped.
    """
    items: list[dict[str, Any]] = []
    cut: list[dict[str, Any]] = []
    used = 0
    for item in prepared:
        size = item.size(tier)
        if used + size <= budget:
            items.append(item.payload(tier))
            used += size
        else:
            cut.append({"slug": item.row.get("slug"), "reason": _CUT_REASON_BUDGET, "tier": tier})
    return _result(namespace, budget, tier, items, cut, used=used, truncated=truncated)


def _fits_whole(tier: int, budget: int, prepared: Sequence[_Prepared]) -> bool:
    """True when every record's ``tier`` payload fits the budget together."""
    return sum(item.size(tier) for item in prepared) <= budget


def _empty_result(namespace: str, budget: int, *, truncated: bool) -> dict[str, Any]:
    return _result(namespace, budget, 0, [], [], used=0, truncated=truncated)


async def read_compiled_records(
    backend: Any,
    *,
    namespace: str,
    budget: int = DEFAULT_TOKEN_BUDGET,
    tier: int | None = None,
    state: str | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    """Read compiled records in one namespace under a token budget.

    ``backend`` is the persistence facade; the read goes through
    ``require_pinakes_records`` so a backend that does not advertise the
    capability fails with the usual capability error rather than an
    ``AttributeError``. The record window is read in one transaction; the
    per-record claims and provenance reads join the same transaction, so
    one call sees one consistent picture of the corpus.

    ``budget`` is the caller's token budget (validated bounds, estimator-
    counted). ``tier`` requests one tier explicitly (0, 1 or 2); when it is
    ``None`` the highest tier whose records all fit the budget is served.
    ``state`` narrows to one servable lifecycle state and ``limit`` bounds
    the record window. The returned document carries the served ``tier``,
    ``tokens_used`` against ``budget``, the ``items`` at that tier, the
    ``cut`` list naming what the budget dropped, and the ``truncated``
    flag when the record window stopped before the corpus.

    Lifecycle state is not the only exclusion: a record whose provenance
    carries a source with a vault state other than open/clean is skipped as
    well (:func:`sources_served`), the same gate the export applies before
    it redacts such a record as ``source_vaulted``.
    """
    from mnemos.persistence.base import require_pinakes_records

    budget = _bound_budget(budget)
    limit = _bound_limit(limit if limit is not None else MAX_RECORDS_PER_READ)
    state = _bound_state(state)
    tier = _bound_tier(tier)

    records_repo = require_pinakes_records(backend)
    prepared: list[_Prepared] = []
    async with backend.transactional() as tx:
        rows = await records_repo.list_records(
            tx,
            namespace=namespace,
            state=state,
            states=sorted(SERVABLE_STATES),
            limit=limit,
        )
        # The window is a bound, never a promise: when the corpus is longer
        # than the window the read stopped early and says so. The window is
        # narrowed to the servable states in the query itself, so a window
        # full of unservable rows (candidate, stale, quarantined) is not
        # filled with rows the read then drops: the rows it reads are rows
        # it can serve, and the flag reports whether more servable records
        # may exist past the window.
        truncated = len(rows) >= limit
        for row in rows:
            if not _state_served(row):
                # A repository that serves a row in a state this read does
                # not serve (an engine whose state narrowing did not apply)
                # is skipped, never cut — a cut names an item the budget
                # dropped, not one the state excluded.
                continue
            slug = str(row.get("slug") or "")
            claims = await records_repo.list_claims(tx, namespace=namespace, slug=slug)
            sources = await records_repo.list_record_sources(tx, namespace=namespace, slug=slug)
            if not sources_served(sources):
                # A record whose provenance carries a vault state other than
                # open/clean is skipped here as well: the export source gate
                # redacts it as ``source_vaulted``, so serving it live would
                # leak exactly what that redaction protects. Skipped, never
                # cut — a cut names an item the budget dropped.
                continue
            prepared.append(_prepare(row, claims, sources))

    if not prepared:
        return _empty_result(namespace, budget, truncated=truncated)

    if tier is not None:
        return _pack_tier(namespace, budget, tier, prepared, truncated=truncated)
    # The highest tier every record fits in full, descending; when not even
    # the index carries every record, the index prefix that fits is served
    # and the rest is named cut. One packer serves all three outcomes.
    for candidate in (2, 1, 0):
        if candidate == 0 or _fits_whole(candidate, budget, prepared):
            return _pack_tier(namespace, budget, candidate, prepared, truncated=truncated)
    raise AssertionError("unreachable: tier 0 always packs")


__all__ = [
    "DEFAULT_TOKEN_BUDGET",
    "MAX_RECORDS_PER_READ",
    "MAX_TOKEN_BUDGET",
    "OPEN_VAULT_STATES",
    "READ_TIERS",
    "SERVABLE_STATES",
    "is_source_served",
    "read_compiled_records",
    "resolve_read_scope",
    "sources_served",
]
