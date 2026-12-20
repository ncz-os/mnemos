"""PINAKES review lifecycle — state machine, hash fence, and confidence rules.

A PINAKES letter moves through three review states::

    draft ──verify──▶ verified ──publish──▶ published
      ▲                  │                    │
      └───revise─────────┴────retract─────────┘

The rules live here, not in storage, so every caller (REST route, MCP tool,
CLI) applies the same transitions. Persistence only stores the result and
enforces the fences atomically; :mod:`mnemos.domain.pinakes.lifecycle` wires
the two together.

Three independent fences protect content:

1. **State fence** — only the transitions in :data:`ALLOWED_TRANSITIONS` (and
   only from a role that may publish, for ``publish``) are accepted.
2. **Content-hash fence** — a write carries the ``content_hash`` the writer
   compiled against. If the stored hash is anything else (another compiler or
   a hand edit landed first) the write is a stale write and is refused. This is
   the hand-edit protection: a manual edit stamps a new hash, and the next
   compiler pass that carries the old hash cannot overwrite it.
3. **Review fence** — once a letter is ``published`` its content is frozen for
   automated writers: a compiler may only replace it through the
   ``revise`` -> ``draft`` transition, never by a direct write.

Defaults the caller may not silently weaken:

* a letter with no confidence score starts at :data:`DEFAULT_INITIAL_CONFIDENCE`;
* a ``publish`` with no score keeps the current score — the caller passes the
  stored score as ``current_confidence``, and the floor is applied to that
  value, so a letter left at the default cannot publish by omitting a score;
* a ``publish`` whose score is below :data:`PUBLISH_CONFIDENCE_FLOOR` is
  refused, so publishing is always an explicit, scored act.

Every refusal is represented by a :class:`Rejection` carrying a stable reason
code, so a caller can feed the reason back to the drafter instead of guessing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, TypeAlias

from mnemos.persistence.base import StaleContentHash as _StorageStaleContentHash

ReviewState: TypeAlias = Literal["draft", "verified", "published"]

DEFAULT_STATE: ReviewState = "draft"
PUBLISHED_STATE: ReviewState = "published"
REVIEW_STATES: tuple[ReviewState, ...] = ("draft", "verified", "published")

# Lowest confidence that may reach ``published``. A publish below it is
# rejected with :data:`REJECT_PUBLISH_LOW_CONFIDENCE`.
PUBLISH_CONFIDENCE_FLOOR = 0.7

# Score assigned when a letter is filed with no explicit confidence.
DEFAULT_INITIAL_CONFIDENCE = 0.5

# The role allowed to move a letter to ``published``.
PUBLISH_ROLE = "editor"

#: Accepted transitions, keyed by ``(from_state, action)``. An action absent
#: from this table is rejected with :data:`REVIEW_TRANSITION_REJECTED`.
#:
#: There is deliberately no ``("draft", "publish")`` entry: publication is
#: reachable only from ``verified``, so the documented
#: ``draft`` -> ``verified`` -> ``published`` lifecycle holds and no caller can
#: skip the review step (the module docstring, the P3 roadmap entry in
#: ``docs/PINAKES.md`` and the shipped review tables all describe that order).
ALLOWED_TRANSITIONS: dict[tuple[str, str], ReviewState] = {
    ("draft", "verify"): "verified",
    ("draft", "revise"): "draft",
    ("verified", "publish"): "published",
    ("verified", "reject"): "draft",
    ("published", "revise"): "draft",
    ("published", "retract"): "draft",
}

#: Actions that leave the letter's reviewed content no longer current: the
#: row is stamped stale (``invalidated_at``) so the record shows that the
#: stored review predates the content. ``verify`` is the one action that
#: clears the marker, because a reviewer has just attested to the content that
#: the marker said was unreviewed.
INVALIDATING_ACTIONS: frozenset[str] = frozenset({"revise", "reject", "retract"})

#: The action after which the content is reviewed again, so a stale marker set
#: by an earlier edit or transition no longer applies.
VALIDATING_ACTION = "verify"

# Reason codes. Stable strings — a caller matches on them.
REVIEW_TRANSITION_REJECTED = "transition_rejected"
REVIEW_NOT_AUTHORIZED = "not_authorized"
REVIEW_REJECTED_ALREADY = "already_rejected"
REVIEW_DELETED = "deleted"
REVIEW_STALE_HASH = "stale_hash"
REVIEW_MANUAL_EDIT_PROTECTED = "manual_edit_protected"
REVIEW_PUBLISH_LOW_CONFIDENCE = "publish_low_confidence"

REVIEW_REASONS: frozenset[str] = frozenset(
    {
        REVIEW_TRANSITION_REJECTED,
        REVIEW_NOT_AUTHORIZED,
        REVIEW_REJECTED_ALREADY,
        REVIEW_DELETED,
        REVIEW_STALE_HASH,
        REVIEW_PUBLISH_LOW_CONFIDENCE,
        REVIEW_MANUAL_EDIT_PROTECTED,
    }
)


class InvalidPublishTransition(ValueError):
    """An invalid or unauthorised review transition was attempted.

    ``reason`` is one of the ``REVIEW_*`` codes so the caller can return a
    precise refusal. The message names the states and action only — it never
    carries page content.
    """

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        super().__init__(detail)


#: A content write carried a ``content_hash`` that is no longer current.
#:
#: Raised when the stored hash is no longer the one the write was prepared
#: against — the letter was edited by hand or by another compiler since. This
#: is the storage layer's own exception, re-exported here so a caller that
#: catches the domain name also catches what the adapter raises; declaring a
#: second class would leave the two unable to catch each other.
StaleContentHash = _StorageStaleContentHash


@dataclass(frozen=True)
class ReviewItem:
    """One letter's review state, as stored."""

    namespace: str
    slug: str
    state: ReviewState
    content_hash: str | None = None
    confidence: float = DEFAULT_INITIAL_CONFIDENCE
    revision: int = 0
    reviewer: str | None = None
    #: The source metadata the compiler recorded with this content: the raw
    #: source reference, its type, and (once a reviewer has attributed one) the
    #: source trust tier with its provenance record. The publish trust gate
    #: reads this record and nothing else, so a tier claim living only inside
    #: page text never counts.
    source_metadata: dict[str, Any] | None = None
    invalidated_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class Rejection:
    """One piece of feedback recorded against a letter's draft.

    Created when a reviewer rejects a revision (``reject`` / ``retract``) or
    when a transition is refused. :attr:`revision` is the revision the
    feedback applies to, so a later revision does not silently inherit it.
    """

    namespace: str
    slug: str
    revision: int
    reason: str
    detail: str = ""
    rejected_by: str | None = None
    created_at: datetime | None = None


@dataclass(frozen=True)
class TransitionPlan:
    """The result of validating a request to move a letter's state.

    ``accepted`` is False exactly when :attr:`rejection_reason` is set; a
    refused plan never touches storage. On success the plan carries the resolved
    target state (``None`` for the no-op ``revise`` from ``draft``), the
    resolved confidence, and whether the caller must clear any outstanding
    rejection feedback.
    """

    accepted: bool
    action: str
    target_state: ReviewState | None = None
    confidence: float | None = None
    record_rejection: bool = False
    rejection_reason: str | None = None
    rejection_display: str | None = None
    detail: str = ""
    rejection: Rejection | None = None

    @property
    def noop(self) -> bool:
        return self.accepted and self.target_state is None


def clamp_confidence(value: object, *, default: float | None = None) -> float | None:
    """Return ``value`` as a score in ``[0, 1]``.

    ``None`` returns ``default``. A non-numeric value or one outside the unit
    interval raises ``ValueError`` — a bad score is a caller bug, not a value
    to round into range.
    """
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("confidence must be a number in [0, 1]")
    score = float(value)
    if not 0.0 <= score <= 1.0:
        raise ValueError("confidence must be a number in [0, 1]")
    return score


def _reject(action: str, reason: str, detail: str) -> TransitionPlan:
    # The refusal carries the reason code in ``detail`` and a display string
    # naming the states involved; nothing about the letter's content.
    return TransitionPlan(
        accepted=False,
        action=action,
        rejection_reason=reason,
        rejection_display=f"{reason}: {detail}",
        detail=detail,
    )


def plan_transition(
    current: str,
    action: str,
    *,
    confidence: object = None,
    role: str | None = None,
    current_confidence: object = None,
) -> TransitionPlan:
    """Validate one review action against the current state.

    Pure function: no storage, no side effects. Returns an accepted plan or a
    refused one carrying a stable reason code.

    ``current_confidence`` is the score stored on the letter today. A
    ``publish`` that carries no score keeps that score, and the publish floor
    is applied to whichever score is in effect — so omitting the score cannot
    let a letter left at :data:`DEFAULT_INITIAL_CONFIDENCE` publish.
    """
    if current not in REVIEW_STATES:
        raise ValueError(f"unknown review state {current!r}")
    try:
        target = ALLOWED_TRANSITIONS[(current, action)]
    except KeyError:
        reason = REVIEW_REJECTED_ALREADY if current == "draft" and action == "reject" else REVIEW_TRANSITION_REJECTED
        detail = f"{action!r} is not allowed from {current!r}"
        return _reject(action, reason, detail)
    if target == "published" and role != PUBLISH_ROLE:
        # Publishing is an explicit, privileged act.
        detail = f"role {role!r} may not publish"
        return _reject(action, REVIEW_NOT_AUTHORIZED, detail)
    supplied = clamp_confidence(confidence)
    if target == "published":
        # Resolve the score the letter will carry: the supplied one, or the
        # stored one when the caller asks to keep it. The floor is enforced on
        # the resolved value, never skipped because the caller stayed silent.
        score = supplied if supplied is not None else clamp_confidence(current_confidence)
        if score is None:
            # No supplied score and no stored score to fall back on: there is
            # nothing to judge against the floor, so publication is refused
            # rather than assumed safe.
            detail = "publish requires a confidence score and the letter has none"
            return _reject(action, REVIEW_PUBLISH_LOW_CONFIDENCE, detail)
        if score < PUBLISH_CONFIDENCE_FLOOR:
            detail = f"confidence {score:.2f} is below the publish floor {PUBLISH_CONFIDENCE_FLOOR:.2f}"
            return _reject(action, REVIEW_PUBLISH_LOW_CONFIDENCE, detail)
        # The plan keeps the effective score so a caller that supplied none
        # writes back the value it judged — the row is never left with an
        # unjudged score.
        return TransitionPlan(
            accepted=True,
            action=action,
            target_state=target,
            confidence=score,
        )
    record_rejection = action in {"reject", "retract"}
    return TransitionPlan(
        accepted=True,
        action=action,
        target_state=target,
        confidence=supplied,
        record_rejection=record_rejection,
    )


def is_fenced_for_automated_write(item: ReviewItem | None) -> bool:
    """True when an automated writer may not replace a letter's content.

    A published letter is frozen: a compiler may only replace it through the
    ``revise`` -> ``draft`` transition, never by a direct write. A missing
    item is a first compile and is never fenced.

    ``invalidated_at`` is *not* a fence. It marks a letter whose reviewed
    content was replaced or withdrawn (a retract, a revise, a reject, a manual
    edit of reviewed content) so a reviewer can see that the stored review
    predates the current content. The lifecycle keeps such a letter out of
    ``published`` by returning it to ``draft``, so enforcement lives in the
    state -- the marker is advisory metadata and does not keep a draft letter
    from being recompiled. A ``verify`` stamps it clear again.
    """
    if item is None:
        return False
    return item.state == PUBLISHED_STATE


def hash_matches(item: ReviewItem | None, expected_content_hash: str | None) -> bool:
    """True when ``expected_content_hash`` is the letter's current hash.

    ``None`` for either side means "no fence": a first compile has no prior
    hash, and a writer that does not carry one is not claiming to be current.

    :class:`~mnemos.domain.pinakes.lifecycle.PinakesLifecycle` does not rely
    on this relaxation — a write to a row that already exists must carry the
    hash it was compiled against. This helper stays for callers that only ask
    a pure question about an item they have in hand.
    """
    if item is None or expected_content_hash is None:
        return True
    return item.content_hash == expected_content_hash


__all__ = [
    "ALLOWED_TRANSITIONS",
    "DEFAULT_INITIAL_CONFIDENCE",
    "DEFAULT_STATE",
    "INVALIDATING_ACTIONS",
    "InvalidPublishTransition",
    "PUBLISH_CONFIDENCE_FLOOR",
    "PUBLISH_ROLE",
    "PUBLISHED_STATE",
    "REVIEW_MANUAL_EDIT_PROTECTED",
    "REVIEW_NOT_AUTHORIZED",
    "REVIEW_PUBLISH_LOW_CONFIDENCE",
    "REVIEW_REASONS",
    "REVIEW_REJECTED_ALREADY",
    "REVIEW_STALE_HASH",
    "REVIEW_STATES",
    "REVIEW_TRANSITION_REJECTED",
    "Rejection",
    "ReviewItem",
    "ReviewState",
    "StaleContentHash",
    "TransitionPlan",
    "VALIDATING_ACTION",
    "clamp_confidence",
    "hash_matches",
    "is_fenced_for_automated_write",
    "plan_transition",
]
