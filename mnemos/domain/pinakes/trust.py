"""PINAKES external-source trust — source tiers and the publish gate (P5).

A corpus can be compiled from sources the operator wrote and from sources
someone else wrote. The two do not carry the same authority: a page compiled
from a source the caller does not control may contain text written to steer
the agent that later reads it. This module makes that distinction explicit and
enforces it at publication, so an imported document cannot *cause* a page to
reach ``published`` and cannot *raise* the page's own trust tier.

Nothing here executes or interprets retrieved text. Corpus text stays reference
data everywhere it is returned (see :mod:`mnemos.core.injection_defense` and
the framing in :mod:`mnemos.mcp.tools.pinakes`); this module only decides, from
metadata a caller supplies, what tier a page's source carries and whether a
publish may proceed.

The design has four parts:

* **Tiers** — :data:`SOURCE_TIERS` orders sources from least to most trusted.
  :data:`TRUSTED_SOURCE_TIERS` are the tiers a publish gate accepts; everything
  else, including an absent or unreadable stamp, is untrusted.
* **Attribution** — a page's tier is resolved by :func:`resolve_source_tier`. A
  trusted tier only takes effect when the page carries a matching reviewer
  provenance record (:func:`attribution_record`), so a tier claim stamped into
  a page compiled from external content is not read as fact. The resolver is a
  function of metadata only, never of page content.
* **Gate** — :func:`evaluate_publish` is the pure decision. A trusted source
  tier publishes without further ceremony; an untrusted one publishes only when
  the caller both holds :data:`TRUSTED_REVIEWER_ROLE` and explicitly attests the
  source, so an editor cannot be steered into publishing imported content by the
  content itself.
* **Attribution plan** — :func:`plan_attribution` validates a request to change
  a page's recorded tier. Only a reviewer may raise a tier, and only by one
  step at a time, so a single call cannot skip the attestation in between.

Every refusal carries a stable reason code in :data:`TRUST_REASONS`, so a
caller can feed it back the same way review feedback is fed back. The codes are
deliberately distinct from the review lifecycle's: an untrusted source is a
*trust* refusal, not a state or confidence refusal, and conflating the two
would report the wrong fix.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

#: Least-trusted tier: content pulled from outside the operator's control.
TIER_EXTERNAL = "external"

#: A source the operator imported deliberately but does not author.
TIER_IMPORTED = "imported"

#: A source authored inside the operator's own organisation.
TIER_INTERNAL = "internal"

#: Most-trusted tier: content a reviewer inspected and attested to.
TIER_CURATED = "curated"

#: Tiers from least to most trusted. Order is significant.
SOURCE_TIERS: tuple[str, ...] = (TIER_EXTERNAL, TIER_IMPORTED, TIER_INTERNAL, TIER_CURATED)

#: Tiers a publish gate accepts without a trusted reviewer.
TRUSTED_SOURCE_TIERS: frozenset[str] = frozenset({TIER_INTERNAL, TIER_CURATED})

#: The tier a page is treated as when its source names none. An unlabelled
#: source is not assumed safe.
DEFAULT_SOURCE_TIER = TIER_EXTERNAL

#: Role a caller must hold to publish an untrusted page or raise a tier.
TRUSTED_REVIEWER_ROLE = "editor"

#: Metadata key naming the tier of the page's raw source.
SOURCE_TIER_KEY = "source_tier"

#: Metadata key carrying the provenance record of the tier attribution.
ATTRIBUTION_KEY = "source_tier_attribution"

#: Provenance origins. Only :data:`ATTRIBUTION_REVIEWER` may attribute a
#: trusted tier; :data:`ATTRIBUTION_IMPORT` is recorded but never trusted.
ATTRIBUTION_IMPORT = "import"
ATTRIBUTION_REVIEWER = "reviewer"

# Reason codes. Stable strings — a caller matches on them.
TRUST_MIN_TIER_REQUIRED = "trust_min_tier_required"
TRUST_TIER_NOT_ELEVATED = "trust_tier_not_elevated"
TRUST_TIER_UNKNOWN = "trust_tier_unknown"
TRUST_TIER_STEP_TOO_LARGE = "trust_tier_step_too_large"
TRUST_PROVENANCE_UNRECORDED = "trust_provenance_unrecorded"
TRUST_SOURCE_MISSING = "trust_source_missing"

TRUST_REASONS: frozenset[str] = frozenset(
    {
        TRUST_MIN_TIER_REQUIRED,
        TRUST_TIER_NOT_ELEVATED,
        TRUST_TIER_UNKNOWN,
        TRUST_TIER_STEP_TOO_LARGE,
        TRUST_PROVENANCE_UNRECORDED,
        TRUST_SOURCE_MISSING,
    }
)


class _TrustRefusal(ValueError):
    """Base for trust refusals; carries a stable ``reason`` code.

    The message names the slug and the reason only — it never carries page
    content.
    """

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        super().__init__(detail)


class SourceTierBelowGate(_TrustRefusal):
    """A publish was attempted on a page compiled from an untrusted source.

    Raised by :meth:`mnemos.domain.pinakes.lifecycle.PinakesLifecycle.transition`
    for a ``publish`` whose page carries a source tier the gate does not
    accept and whose caller is not a trusted reviewer. The letter stays in
    whatever state it was in; nothing is written.
    """


class SourceTierNotElevated(_TrustRefusal):
    """A tier attribution was refused because it would elevate without a reviewer.

    Raised when an import or an unidentified caller tries to move a page to a
    trusted tier, or when a single call would skip an intermediate tier.
    """


class ProvenanceNotRecorded(_TrustRefusal):
    """An approved publish could not record the evidence it rested on.

    Raised by :meth:`mnemos.domain.pinakes.lifecycle.PinakesLifecycle.transition`
    when the review row the publish just wrote has gone away under it, so the
    provenance has nowhere to live. The publish is refused rather than
    committed unaudited; the caller's transaction rolls back and the letter
    keeps its previous state.

    This is deliberately distinct from
    :class:`~mnemos.domain.pinakes.review.StaleContentHash`, which the same
    path raises for a *lost compare-and-set*: there the row still exists and
    a retry can succeed, whereas here there is no row to retry against. A
    caller that treats "retry" as safe must be able to tell the two apart.
    """


def normalize_tier(value: object) -> str:
    """Return the canonical tier name for ``value``.

    An absent value (``None``) is :data:`DEFAULT_SOURCE_TIER`. Every other
    input must name a real tier: an unknown label, a non-string, or a blank
    string raises ``ValueError`` rather than silently downgrading or
    upgrading. A caller that misspells ``internal`` -- or sends an empty
    string where it meant to omit the value -- must not get either answer;
    silently reading a blank as "untrusted" would also make a corrupted
    stamp indistinguishable from an honest omission to anything that
    matches on the result. Callers that must fail closed instead of raising
    (for example :func:`resolve_source_tier`, reading stored metadata) catch
    this and apply the default themselves.
    """
    if value is None:
        return DEFAULT_SOURCE_TIER
    if not isinstance(value, str):
        raise ValueError("source tier must be a string")
    tier = value.strip().lower()
    if not tier:
        raise ValueError("source tier must not be blank")
    if tier not in SOURCE_TIERS:
        supported = ", ".join(SOURCE_TIERS)
        raise ValueError(f"source tier must be one of: {supported}")
    return tier


def tier_rank(tier: str) -> int:
    """Return the ordinal position of ``tier`` in :data:`SOURCE_TIERS`."""
    try:
        return SOURCE_TIERS.index(tier)
    except ValueError:
        raise ValueError(f"unknown source tier {tier!r}") from None


def is_trusted_tier(tier: str) -> bool:
    """True when ``tier`` is one a publish gate accepts without a reviewer."""
    return tier in TRUSTED_SOURCE_TIERS


def attribution_record(
    *,
    source: object,
    source_type: object,
    tier: str,
    recorded_by: object,
    origin: str = ATTRIBUTION_REVIEWER,
) -> dict[str, Any]:
    """Build the provenance record that makes a tier attribution take effect.

    The record names the exact source it applies to, the reviewer that
    recorded it, and whether the attribution came from a reviewer or from an
    import. :func:`resolve_source_tier` refuses any record that does not carry
    :data:`ATTRIBUTION_REVIEWER` as its origin, so an ingest step that stamps
    its own tier gains nothing.
    """
    canonical = normalize_tier(tier)
    if not isinstance(source, str) or not source.strip():
        raise ValueError("attribution requires a non-empty source reference")
    if not isinstance(recorded_by, str) or not recorded_by.strip():
        raise ValueError("attribution requires a reviewer identifier")
    if origin not in (ATTRIBUTION_IMPORT, ATTRIBUTION_REVIEWER):
        raise ValueError("attribution origin must be 'import' or 'reviewer'")
    record: dict[str, Any] = {
        "source": source,
        "tier": canonical,
        "recorded_by": recorded_by,
        "origin": origin,
    }
    # ``source_type`` is descriptive and optional: it is copied only when it is
    # a non-blank string, so the key never holds a placeholder that a reader
    # would have to special-case.
    if isinstance(source_type, str) and source_type.strip():
        record["source_type"] = source_type
    return record


def _reviewer_record_applies(record: object, source: object, tier: str) -> bool:
    """True when ``record`` is a reviewer attestation of ``tier`` for ``source``.

    Every condition is required for the record to count:

    * it is a mapping at all;
    * it names a non-empty source *equal* to the page's own source reference,
      so a record copied from another page does not apply;
    * its origin is :data:`ATTRIBUTION_REVIEWER` (an ingest stamp never
      counts);
    * it names an identified reviewer (non-blank string); and
    * the tier it attests to is exactly the tier the page claims, so a record
      for a lower tier cannot vouch for a higher one.
    """
    if not isinstance(record, Mapping):
        return False
    # A page with no source reference cannot be attributed: there is nothing
    # for the reviewer to have inspected.
    if not isinstance(source, str) or not source.strip():
        return False
    recorded_by = record.get("recorded_by")
    if not isinstance(recorded_by, str) or not recorded_by.strip():
        return False
    return (
        record.get("source") == source and record.get("origin") == ATTRIBUTION_REVIEWER and record.get("tier") == tier
    )


def resolve_source_tier(metadata: Mapping[str, Any] | None) -> tuple[str, dict[str, Any] | None]:
    """Return the effective tier of a page's source and the record behind it.

    Resolution order, each step bounded before it is used:

    1. the page's ``source_tier`` is read and normalised; an unknown,
       non-string or blank label fails closed to
       :data:`DEFAULT_SOURCE_TIER` rather than raising into a caller that
       treats an exception as "carry on";
    2. a trusted tier only stands when a reviewer provenance record names the
       same source the page names, so a tier stamped into a page compiled
       from external content is ignored and the page falls back to
       :data:`DEFAULT_SOURCE_TIER`;
    3. an untrusted tier stands as recorded, with no record behind it.

    A page with no ``source_tier`` is :data:`DEFAULT_SOURCE_TIER`, untrusted.
    The function never looks at page content, so no amount of text inside a
    page can change the answer.

    Post-condition, relied on by every caller and asserted by the tests: the
    returned tier is a member of :data:`TRUSTED_SOURCE_TIERS` **only** when the
    second element is the reviewer record that established it. An untrusted
    claim (``external`` / ``imported``) is returned as recorded with no record;
    a *trusted* claim that is not backed by valid provenance is downgraded to
    :data:`DEFAULT_SOURCE_TIER` and never returned as a trusted string. A
    malformed tier label fails closed to :data:`DEFAULT_SOURCE_TIER` rather
    than raising: a corrupt stamp must not crash the caller, and it must not be
    read as anything better than untrusted.
    """
    if not isinstance(metadata, Mapping):
        return DEFAULT_SOURCE_TIER, None
    claimed = metadata.get(SOURCE_TIER_KEY)
    if claimed is None:
        return DEFAULT_SOURCE_TIER, None
    try:
        tier = normalize_tier(claimed)
    except ValueError:
        # An unknown or non-string tier is corruption, not a verifiable claim.
        # Fail closed to the untrusted default; do not surface the bad label.
        return DEFAULT_SOURCE_TIER, None
    if not is_trusted_tier(tier):
        # Untrusted tiers stand as recorded, and carry no provenance record:
        # there is nothing a gate would accept on the strength of one.
        return tier, None
    record = metadata.get(ATTRIBUTION_KEY)
    source = metadata.get("source")
    if _reviewer_record_applies(record, source, tier):
        assert isinstance(record, Mapping)  # narrowed by the check above
        return tier, dict(record)
    # A trusted claim with no valid reviewer provenance is not trusted. Return
    # the untrusted default -- never the claimed trusted string -- so a caller
    # that inspects only the tier cannot read an unattested claim as trusted.
    return DEFAULT_SOURCE_TIER, None


@dataclass(frozen=True)
class PublishRequest:
    """One request to move a letter to ``published``.

    ``reviewer`` is the identity of the caller and ``role`` the role it
    presents. A trusted source tier publishes without further ceremony; an
    *untrusted* source (external or imported) publishes only when the caller is
    also a :data:`TRUSTED_REVIEWER_ROLE` **and** sets ``attest_source`` -- the
    reviewer's explicit, recorded statement that they inspected this exact
    source. Role alone is not enough: an editor acting on text an imported page
    steered them toward is the attack this gate exists to stop, so publishing an
    untrusted page is one deliberate act by an identified reviewer, not the
    ordinary transition.
    """

    namespace: str
    slug: str
    reviewer: str | None = None
    role: str | None = None
    #: True when the caller deliberately attests the page's source as publishable.
    attest_source: bool = False


@dataclass(frozen=True)
class PublishDecision:
    """The outcome of :func:`evaluate_publish` or :func:`plan_attribution`.

    ``approved`` is False exactly when :attr:`reason` is set. On an approval
    :attr:`source_tier` and :attr:`provenance` describe the evidence the
    decision rested on, so the caller can persist them with the row. For a
    trusted tier that is the reviewer record already on the page; for a
    reviewer-attested publish of an untrusted page it is the record of *that*
    attestation, naming the reviewer from the request.
    """

    approved: bool
    source_tier: str
    provenance: dict[str, Any] | None = None
    reason: str | None = None
    detail: str = ""


def evaluate_publish(request: PublishRequest, metadata: Mapping[str, Any] | None) -> PublishDecision:
    """Decide whether ``request`` may publish the page described by ``metadata``.

    Pure: no storage, no side effects. The page metadata is the only input
    that describes the source; the request describes who is asking.

    * A trusted source tier is approved; the decision records which tier and
      the record that established it.
    * An untrusted source tier is approved only when the caller is a
      :data:`TRUSTED_REVIEWER_ROLE` **and** sets ``attest_source``: the
      reviewer's deliberate, identified statement that they inspected this
      exact source. The decision then carries a *new* attribution record naming
      that reviewer as the one who attested the source, so the publish is
      recorded with its reviewer rather than assumed from the page's own
      stamp. An untrusted tier resolves to no record in the first place (see
      :func:`resolve_source_tier`), so there is nothing to inherit from the
      page metadata -- the provenance is the act of attestation itself.
    * Anyone else asking to publish an untrusted page is refused with
      :data:`TRUST_MIN_TIER_REQUIRED`. That includes a reviewer who has not
      attested the source: clicking publish is not the same act as vouching
      for where the content came from.
    """
    tier, record = resolve_source_tier(metadata)
    if is_trusted_tier(tier):
        return PublishDecision(approved=True, source_tier=tier, provenance=record)
    if request.reviewer is None or request.role != TRUSTED_REVIEWER_ROLE or not request.attest_source:
        return PublishDecision(
            approved=False,
            source_tier=tier,
            reason=TRUST_MIN_TIER_REQUIRED,
            detail=(
                f"page {request.slug!r} is compiled from a {tier!r} source and "
                "may only be published by a trusted reviewer who attests that source"
            ),
        )
    return PublishDecision(
        approved=True,
        source_tier=tier,
        provenance=_attestation_provenance(request, metadata=metadata, tier=tier),
    )


def _attestation_provenance(
    request: PublishRequest,
    *,
    metadata: Mapping[str, Any] | None,
    tier: str,
) -> dict[str, Any]:
    """Build the provenance record for a reviewer-attested publish.

    The record names the attesting reviewer from the *request* (identity and
    role), never from the page metadata, so a stamp carried in imported
    metadata cannot claim the publish was vouched for by someone else. The
    source reference and type are carried along when the page names them; a
    page with no source reference still gets a record of the attestation, with
    ``source`` left out rather than invented.

    :func:`attribution_record` enforces the parts a gate relies on: a
    non-blank reviewer, and :data:`ATTRIBUTION_REVIEWER` as the origin. The
    role travels as an extra key so the audit trail states how the caller was
    authorised.

    ``source_type`` is present exactly when the page names a source type and
    the record names a source it would describe; it is never a key holding
    ``None``. A page that names a source but no type still gets a valid
    record -- the type is descriptive, not something the gate reads.
    """
    source = metadata.get("source") if isinstance(metadata, Mapping) else None
    source_type = metadata.get("source_type") if isinstance(metadata, Mapping) else None
    has_source = isinstance(source, str) and bool(source.strip())
    if has_source:
        # ``attribution_record`` validates the source genuinely and is the one
        # documented record shape (``source``, ``tier``, ``recorded_by``,
        # ``origin`` and, when named, ``source_type``). Build through it and
        # keep what it returns -- reassigning with a hand-built dict would
        # drop ``source`` for exactly the pages that name one.
        record = attribution_record(
            source=source,
            source_type=source_type,
            tier=tier,
            recorded_by=request.reviewer,
            origin=ATTRIBUTION_REVIEWER,
        )
    else:
        record = {
            "tier": normalize_tier(tier),
            "recorded_by": request.reviewer,
            "origin": ATTRIBUTION_REVIEWER,
        }
    # Role travels as an extra key on the record ``attribution_record``
    # returned: it states how the caller was authorised, and the documented
    # attestation shape includes it.
    record["role"] = request.role
    return record


@dataclass(frozen=True)
class TierAttribution:
    """One request to attribute a source tier to a page.

    ``origin`` distinguishes a reviewer attestation from an ingest step
    stamping its own guess. Only :data:`ATTRIBUTION_REVIEWER` may move a page
    to a trusted tier.
    """

    namespace: str
    slug: str
    tier: str
    recorded_by: str | None = None
    origin: str = ATTRIBUTION_REVIEWER
    source: str | None = None
    source_type: str | None = None


def plan_attribution(
    attribution: TierAttribution,
    metadata: Mapping[str, Any] | None,
) -> tuple[dict[str, Any] | None, str | None, str]:
    """Validate one tier attribution and return the metadata to write.

    Returns ``(metadata_patch, reason, detail)``. On success ``reason`` is
    ``None`` and ``metadata_patch`` carries the ``source_tier`` and
    ``source_tier_attribution`` keys to record. On refusal the patch is
    ``None`` and ``reason`` is a stable code.

    The checks, in order:

    * the requested tier is a real tier, else ``ValueError`` (caller bug);
    * every attribution names an identified reviewer, else
      :data:`TRUST_TIER_NOT_ELEVATED` -- an anonymous attribution records
      nothing a later gate could rely on, at any tier;
    * raising a page *out of* :data:`DEFAULT_SOURCE_TIER` -- that is, giving it
      its first trusted tier -- requires a reviewer attestation
      (:data:`ATTRIBUTION_REVIEWER`), and an import cannot give a page a
      trusted tier, else :data:`TRUST_TIER_NOT_ELEVATED`;
    * a raise moves the page at most one tier per call
      (:data:`TRUST_TIER_STEP_TOO_LARGE`), so a single call cannot skip the
      attestation in between;
    * every attribution names the source it applies to -- the page's own source
      reference or an explicit one -- because a tier with no source to attach
      it to is not a statement about anything.

    The page's own content is never inspected: attribution is a decision
    about a source, made by an identified caller, recorded next to the page.
    """
    if _attestation_missing(attribution):
        return None, TRUST_TIER_NOT_ELEVATED, "an attribution requires an identified reviewer"
    tier = normalize_tier(attribution.tier)
    current_tier, _ = resolve_source_tier(metadata)
    metadata_source = metadata.get("source") if isinstance(metadata, Mapping) else None
    if attribution.source is not None:
        effective_source: object = attribution.source
    elif isinstance(metadata_source, str) and metadata_source:
        effective_source = metadata_source
    else:
        effective_source = None
    raising = tier_rank(tier) > tier_rank(current_tier)
    current_rank = tier_rank(current_tier)
    if raising and is_trusted_tier(tier):
        # The first trusted tier a page ever holds is always a reviewer
        # attestation, and an unattributed page has to attest the step in
        # between: the only legal first raise is external -> imported.
        if attribution.origin != ATTRIBUTION_REVIEWER or _attestation_missing(attribution):
            return None, TRUST_TIER_NOT_ELEVATED, f"tier {tier!r} requires an identified reviewer"
        if tier_rank(tier) - current_rank > 1:
            return (
                None,
                TRUST_TIER_STEP_TOO_LARGE,
                f"a tier raise moves one tier at a time; record {SOURCE_TIERS[current_rank + 1]!r} first",
            )
    record = attribution_record(
        source=effective_source,
        source_type=attribution.source_type,
        tier=tier,
        recorded_by=attribution.recorded_by,
        origin=attribution.origin,
    )
    return {SOURCE_TIER_KEY: tier, ATTRIBUTION_KEY: record}, None, ""


def _attestation_missing(attribution: TierAttribution) -> bool:
    """True when a reviewer attestation names no reviewer identity."""
    return not isinstance(attribution.recorded_by, str) or not attribution.recorded_by.strip()


__all__ = [
    "ATTRIBUTION_IMPORT",
    "ATTRIBUTION_KEY",
    "ATTRIBUTION_REVIEWER",
    "DEFAULT_SOURCE_TIER",
    "PublishDecision",
    "PublishRequest",
    "SourceTierBelowGate",
    "SourceTierNotElevated",
    "ProvenanceNotRecorded",
    "SOURCE_TIERS",
    "SOURCE_TIER_KEY",
    "TierAttribution",
    "TIER_CURATED",
    "TIER_EXTERNAL",
    "TIER_IMPORTED",
    "TIER_INTERNAL",
    "TRUSTED_REVIEWER_ROLE",
    "TRUSTED_SOURCE_TIERS",
    "TRUST_MIN_TIER_REQUIRED",
    "TRUST_PROVENANCE_UNRECORDED",
    "TRUST_SOURCE_MISSING",
    "TRUST_REASONS",
    "TRUST_TIER_NOT_ELEVATED",
    "TRUST_TIER_STEP_TOO_LARGE",
    "TRUST_TIER_UNKNOWN",
    "attribution_record",
    "evaluate_publish",
    "is_trusted_tier",
    "normalize_tier",
    "plan_attribution",
    "resolve_source_tier",
    "tier_rank",
]
