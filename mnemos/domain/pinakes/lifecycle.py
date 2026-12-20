"""PINAKES review lifecycle service — the state machine applied through storage.

This module is the single place a letter's review state changes. It composes
the pure rules in :mod:`mnemos.domain.pinakes.review` with the storage
contract :class:`mnemos.persistence.base.PinakesReviewRepository`, which every
shipped engine serves, so a caller never touches a table or a driver:

* :meth:`PinakesLifecycle.write_content` — the compiler path. Fenced by the
  content hash: a write to a letter that already exists must carry the hash it
  was compiled against (``expected_content_hash``), and a write prepared
  against a hash that is no longer stored is refused with
  :class:`~mnemos.persistence.base.StaleContentHash`, so a stale compiler pass
  cannot overwrite a hand edit. A letter that has no row yet is a first
  creation and takes :meth:`PinakesLifecycle.create_content` instead; a write
  that finds a row it did not know about (it lost the first-compile race) is
  refused rather than treated as a first write.
* :meth:`PinakesLifecycle.submit_edit` — the human path. A manual edit stamps a
  new hash and, if a letter had reached ``verified`` or ``published``, returns
  it to ``draft`` and stamps ``invalidated_at`` so it is reviewed again. This
  is what makes the fence in ``write_content`` meaningful: the manual edit
  moves the hash, not the compiler.
* :meth:`PinakesLifecycle.transition` — ``verify`` / ``publish`` / ``reject`` /
  ``revise`` / ``retract``. Invalid or unauthorised transitions raise
  :class:`mnemos.domain.pinakes.review.InvalidPublishTransition`; a transition
  that loses a race returns ``None`` and writes nothing. ``verify`` clears
  ``invalidated_at``: a reviewer has just attested to the content the marker
  said was unreviewed.

Everything runs on the caller's :class:`~mnemos.persistence.base.Transaction`,
so the content write that the fence guards and the review row it stamps commit
or roll back together, and every accepted transition is durable across a
restart on every engine.

Confidence is a score in ``[0, 1]``. A new letter starts at
:data:`~mnemos.domain.pinakes.review.DEFAULT_INITIAL_CONFIDENCE`; publishing
needs an explicit score at or above
:data:`~mnemos.domain.pinakes.review.PUBLISH_CONFIDENCE_FLOOR` and the
:data:`~mnemos.domain.pinakes.review.PUBLISH_ROLE` role. A rejection records
feedback against the exact revision it judged, so a later revision does not
inherit stale feedback.

:meth:`PinakesLifecycle.compile_context` closes the loop (PINAKES feature 5.4):
it reads the feedback recorded against a page and returns it as a bounded,
framed block the next compile of that page is handed, so a rejected draft is
rewritten against what a reviewer said rather than from scratch.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from mnemos.domain.pinakes.compile_context import (
    CompileContext,
    build_compile_context,
)
from mnemos.domain.pinakes.review import (
    DEFAULT_INITIAL_CONFIDENCE,
    DEFAULT_STATE,
    INVALIDATING_ACTIONS,
    PUBLISHED_STATE,
    REVIEW_MANUAL_EDIT_PROTECTED,
    VALIDATING_ACTION,
    InvalidPublishTransition,
    Rejection,
    ReviewItem,
    StaleContentHash,
    clamp_confidence,
    is_fenced_for_automated_write,
    plan_transition,
)
from mnemos.domain.pinakes.trust import (
    ATTRIBUTION_KEY,
    ATTRIBUTION_REVIEWER,
    SOURCE_TIER_KEY,
    TRUST_PROVENANCE_UNRECORDED,
    TRUST_SOURCE_MISSING,
    ProvenanceNotRecorded,
    PublishDecision,
    PublishRequest,
    SourceTierBelowGate,
    SourceTierNotElevated,
    TierAttribution,
    evaluate_publish,
    plan_attribution,
)
from mnemos.persistence.base import (
    PinakesReviewRepository,
    Transaction,
    require_pinakes_review,
)
from mnemos.persistence.pinakes_review import MAX_FEEDBACK_READ_LIMIT, _bound_limit

#: Default feedback window one compile context reads. The repository bounds
#: every read as well; naming the window here keeps the lifecycle's default
#: explicit rather than inherited from whichever constant the adapter uses.
MAX_FEEDBACK_WINDOW = 8


class _TransactionSource(Protocol):
    """Anything that opens a backend-neutral transaction (the backend facade)."""

    def transactional(self, **kwargs: Any) -> Any: ...


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    getter = getattr(row, "get", None)
    if callable(getter):
        return getter(key, default)
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return default


def _decode_source_metadata(value: Any) -> dict[str, Any] | None:
    """Decode a stored ``source_metadata`` column into a mapping.

    The column is a JSON document (TEXT on SQLite/MySQL/Oracle, JSON on the
    engines that have one); a driver may hand it back already parsed, as text,
    or as a LOB handle (an Oracle/Db2 CLOB, a streamed MySQL/MariaDB
    ``LONGTEXT``). A LOB-like value is materialized through its ``read()``
    first; a ``read()`` that fails, or an async ``read()`` returning a
    coroutine that this synchronous helper refuses rather than awaits (no event
    loop to run it on; the coroutine is closed so it never leaks un-awaited),
    is undecodable. Anything unreadable is treated as absent -- the trust gate
    then reads the page as untrusted rather than trusting a half-read record.
    The helper never raises.
    """
    if value is None:
        return None
    if not isinstance(value, (str, bytes, bytearray, memoryview)) and callable(getattr(value, "read", None)):
        # A LOB-like driver value: materialize it through read() first.
        read = value.read
        try:
            value = read()
        except Exception:
            return None
        if inspect.isawaitable(value):
            # Refuse rather than await: no event loop here. Close a real
            # coroutine so it never leaks un-awaited; a raising close() must
            # not leak a second error.
            if inspect.iscoroutine(value):
                try:
                    value.close()
                except Exception:
                    pass
            return None
        if callable(getattr(value, "read", None)):
            # A read() that returns another LOB-like value: refuse, do not chase.
            return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            value = bytes(value).decode("utf-8")
        except (TypeError, ValueError):
            return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError, RecursionError):
            return None
    return dict(value) if isinstance(value, Mapping) else None


def _confidence_from_row(value: Any) -> float:
    """Resolve a stored confidence, defaulting only when it is absent.

    A stored ``0.0`` is a valid score and must survive the round trip, so the
    default is applied on ``None`` alone rather than on a falsy result.
    """
    score = clamp_confidence(value, default=DEFAULT_INITIAL_CONFIDENCE)
    return DEFAULT_INITIAL_CONFIDENCE if score is None else score


def _to_item(namespace: str, slug: str, row: Mapping[str, Any] | None) -> ReviewItem | None:
    if row is None:
        return None
    return ReviewItem(
        namespace=namespace,
        slug=slug,
        state=_row_get(row, "state", DEFAULT_STATE),
        content_hash=_row_get(row, "content_hash"),
        # ``clamp_confidence`` returns a real ``0.0`` for a stored zero score;
        # testing truthiness here would reset it to the default. Only a missing
        # column falls back.
        confidence=_confidence_from_row(_row_get(row, "confidence")),
        revision=int(_row_get(row, "revision", 0) or 0),
        reviewer=_row_get(row, "reviewer"),
        source_metadata=_decode_source_metadata(_row_get(row, "source_metadata")),
        invalidated_at=_row_get(row, "invalidated_at"),
        updated_at=_row_get(row, "updated_at"),
    )


def _to_rejection(namespace: str, slug: str, row: Mapping[str, Any] | None) -> Rejection | None:
    if row is None:
        return None
    return Rejection(
        namespace=_row_get(row, "namespace", namespace) or namespace,
        slug=_row_get(row, "slug", slug) or slug,
        revision=int(_row_get(row, "revision", 0) or 0),
        reason=str(_row_get(row, "reason", "")),
        detail=str(_row_get(row, "detail", "") or ""),
        rejected_by=_row_get(row, "rejected_by"),
        created_at=_row_get(row, "created_at"),
    )


@dataclass(frozen=True)
class ContentWriteResult:
    """Outcome of :meth:`PinakesLifecycle.write_content`."""

    item: ReviewItem
    created: bool
    superseded_revision: int | None = None


@dataclass(frozen=True)
class TransitionResult:
    """Outcome of :meth:`PinakesLifecycle.transition`.

    ``item`` is ``None`` when the transition lost a race and nothing was
    written. ``rejection`` carries the feedback recorded when the action was
    ``reject`` or ``retract``.
    """

    item: ReviewItem | None
    action: str
    rejection: Rejection | None = None

    @property
    def applied(self) -> bool:
        return self.item is not None


class PinakesLifecycle:
    """Review lifecycle operations bound to one backend facade."""

    def __init__(self, backend: _TransactionSource) -> None:
        self._backend = backend

    @classmethod
    def from_backend(cls, backend: object) -> "PinakesLifecycle":
        """Build a lifecycle over ``backend``; raise if it cannot serve it."""
        require_pinakes_review(backend)
        return cls(backend)  # type: ignore[arg-type]

    def _repo(self) -> PinakesReviewRepository:
        return require_pinakes_review(self._backend)

    async def get(
        self,
        *,
        namespace: str,
        slug: str,
        tx: Transaction | None = None,
    ) -> ReviewItem | None:
        """Return the review item for ``slug`` or ``None`` if it has none."""
        repo = self._repo()
        if tx is not None:
            return _to_item(namespace, slug, await repo.get(tx, namespace=namespace, slug=slug))
        async with self._backend.transactional() as own_tx:
            return _to_item(namespace, slug, await repo.get(own_tx, namespace=namespace, slug=slug))

    async def create_content(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        confidence: float | None = None,
        author: str | None = None,
        source_metadata: Mapping[str, Any] | None = None,
    ) -> ContentWriteResult:
        """File a letter that has no review row yet, in ``draft``.

        The first creation is a separate, explicit path: there is no stored
        content to fence against, so no expected hash is accepted here. The
        write is still a compare-and-set — it only creates the row when none
        exists — so a compiler that loses the first-compile race to a hand edit
        or another compiler gets :class:`~mnemos.persistence.base.StaleContentHash`
        instead of replacing what won.
        """
        repo = self._repo()
        row = await repo.record_content_write(
            tx,
            namespace=namespace,
            slug=slug,
            content_hash=content_hash,
            expected_content_hash=None,
            confidence=confidence,
            state=DEFAULT_STATE,
            author=author,
            create_only=True,
            source_metadata=source_metadata,
        )
        return ContentWriteResult(item=_to_item(namespace, slug, row), created=True)

    async def write_content(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        expected_content_hash: str,
        confidence: float | None = None,
        author: str | None = None,
        source_metadata: Mapping[str, Any] | None = None,
    ) -> ContentWriteResult:
        """Record a compiled content write over an existing letter.

        ``expected_content_hash`` is required and is the hash the writer
        compiled against. The write is refused with
        :class:`~mnemos.persistence.base.StaleContentHash` when the letter has
        no row at all (a first creation is :meth:`create_content`), when its
        stored hash is not the expected one (a hand edit or another compiler
        got there first), or when a concurrent transition moved the row between
        the read and the write. It is refused with
        :class:`mnemos.domain.pinakes.review.InvalidPublishTransition` when the
        letter is published and frozen for automated writers.
        """
        if expected_content_hash is None:
            raise ValueError(
                "expected_content_hash is required to write over an existing letter; "
                "use create_content for a first creation"
            )
        repo = self._repo()
        current_row = await repo.get(tx, namespace=namespace, slug=slug)
        current = _to_item(namespace, slug, current_row)
        if current is None:
            raise StaleContentHash()
        if current.content_hash != expected_content_hash:
            raise StaleContentHash()
        if is_fenced_for_automated_write(current):
            raise InvalidPublishTransition(
                REVIEW_MANUAL_EDIT_PROTECTED,
                f"letter {slug!r} is {current.state} and cannot be "
                "replaced by an automated write; revise it to draft first",
            )
        # A content write always describes new content, so it invalidates a
        # prior review: a row that is ``verified`` or ``published`` drops to
        # ``draft`` and is stamped ``invalidated_at``. Publishing is therefore
        # only reachable through an explicit ``verify`` -> ``publish`` on the
        # exact revision that was verified, not by overwriting reviewed
        # content under its old state.
        target_state: str | None = None
        if current.state in {"verified", PUBLISHED_STATE}:
            target_state = DEFAULT_STATE
        row = await repo.record_content_write(
            tx,
            namespace=namespace,
            slug=slug,
            content_hash=content_hash,
            expected_content_hash=expected_content_hash,
            confidence=confidence,
            state=target_state,
            author=author,
            invalidate=target_state == DEFAULT_STATE,
            expected_state=current.state,
            expected_revision=current.revision,
            source_metadata=source_metadata,
        )
        return ContentWriteResult(
            item=_to_item(namespace, slug, row),
            created=False,
        )

    async def submit_edit(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        expected_content_hash: str | None = None,
        author: str | None = None,
    ) -> ContentWriteResult:
        """Record a manual edit and return the letter to review.

        A hand edit is the one writer that may change published content. It
        is still fenced on ``expected_content_hash`` (a reviewer edits what
        they read, not a stale copy; the hash is required for a letter that
        already exists), stamps the new hash, and moves a ``verified`` or
        ``published`` letter back to ``draft``. Moving reviewed content back
        to ``draft`` stamps ``invalidated_at``, so the record shows the stored
        review predates this content; a later ``verify`` clears it.
        """
        repo = self._repo()
        current = _to_item(namespace, slug, await repo.get(tx, namespace=namespace, slug=slug))
        if current is None:
            # There is no stored content to edit, so there is nothing a hash
            # could fence; the edit originates the letter.
            return await self.create_content(
                tx,
                namespace=namespace,
                slug=slug,
                content_hash=content_hash,
                author=author,
            )
        if expected_content_hash is None:
            raise ValueError("expected_content_hash is required to edit an existing letter")
        if current.content_hash != expected_content_hash:
            raise StaleContentHash()
        reviewed = current.state in {"verified", PUBLISHED_STATE}
        row = await repo.record_content_write(
            tx,
            namespace=namespace,
            slug=slug,
            content_hash=content_hash,
            expected_content_hash=expected_content_hash,
            state="draft" if reviewed else None,
            author=author,
            invalidate=reviewed,
            expected_state=current.state,
            expected_revision=current.revision,
        )
        return ContentWriteResult(item=_to_item(namespace, slug, row), created=False)

    async def transition(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        action: str,
        role: str | None = None,
        confidence: float | None = None,
        reviewer: str | None = None,
        detail: str = "",
        observed_revision: int,
        source_metadata: Mapping[str, Any] | None = None,
        attest_source: bool = False,
    ) -> TransitionResult:
        """Apply one review action.

        Refusals raise :class:`InvalidPublishTransition` carrying a stable
        reason code. A claim lost to a concurrent reviewer returns a result
        with ``item=None`` and writes nothing.

        ``publish`` carries a second, independent fence: the source trust gate
        (:mod:`mnemos.domain.pinakes.trust`). The page's stored source metadata
        is read on this transaction and the publish is refused with
        :class:`~mnemos.domain.pinakes.trust.SourceTierBelowGate` unless the
        source is a trusted tier or the caller is a trusted reviewer who sets
        ``attest_source``. Both fences are checked before anything is written,
        and the gate runs against metadata, never against page content — text
        inside an imported page cannot approve its own publication.
        ``source_metadata`` lets a caller pass the page metadata it just read;
        when omitted it is read through the memory repository on the same
        transaction.

        An approved publish records the decision's provenance on the review
        row before the transition completes. That write is part of the
        publish, not a side effect: if it cannot be made the publish is refused
        and the caller's transaction rolls back, so no release ever commits
        without the record of who authorised it. A lost compare-and-set raises
        :class:`~mnemos.domain.pinakes.review.StaleContentHash` (the row exists;
        re-read and retry); a row that has gone away raises
        :class:`~mnemos.domain.pinakes.trust.ProvenanceNotRecorded` (there is
        nothing to retry against).
        """
        repo = self._repo()
        current = _to_item(namespace, slug, await repo.get(tx, namespace=namespace, slug=slug))
        if current is not None and current.revision != observed_revision:
            # The reviewer judged a revision that is no longer the stored one:
            # report a lost claim before planning, so neither a no-op nor a
            # rejection against the newer state can mask the stale view.
            return TransitionResult(item=None, action=action)
        state = current.state if current is not None else DEFAULT_STATE
        # A publish that carries no score keeps the letter's stored score, and
        # the floor is applied to whichever score is in effect — so omitting
        # the score cannot publish a letter left at the initial default.
        plan = plan_transition(
            state,
            action,
            confidence=confidence,
            role=role,
            current_confidence=current.confidence if current is not None else None,
        )
        if not plan.accepted:
            raise InvalidPublishTransition(plan.rejection_reason or "", plan.detail)
        if current is None:
            # A letter with no review row cannot transition: it was never
            # compiled. Refuse rather than invent a state.
            raise InvalidPublishTransition(
                "transition_rejected",
                f"letter {slug!r} has no review record; compile it before {action!r}",
            )
        if plan.noop:
            return TransitionResult(item=current, action=action)
        decision: PublishDecision | None = None
        if action == "publish":
            # The trust gate runs after the state/role/confidence fences (so a
            # caller is never told a publish would have been authorised when it
            # would not) and before any write.
            decision = await self._require_publish_trust(
                tx,
                namespace=namespace,
                slug=slug,
                reviewer=reviewer,
                role=role,
                metadata=source_metadata,
                attest_source=attest_source,
            )
        target = plan.target_state or current.state
        # ``retract`` withdraws published content, so the row is stamped as
        # stale until a reviewer verifies it again. ``revise`` and ``reject``
        # also leave a state in which the content is no longer trusted, so
        # they carry the marker too; a marker that is already set is simply
        # refreshed, which keeps repeat actions idempotent. ``verify`` is the
        # one action that clears the marker: the reviewer has just attested to
        # the content the marker said was unreviewed.
        row = await repo.transition(
            tx,
            namespace=namespace,
            slug=slug,
            expected_state=current.state,
            target_state=target,
            expected_revision=observed_revision,
            confidence=plan.confidence,
            reviewer=reviewer,
            invalidate=action in INVALIDATING_ACTIONS,
            clear_invalidation=action == VALIDATING_ACTION,
        )
        if row is None:
            return TransitionResult(item=None, action=action)
        if decision is not None and decision.provenance is not None:
            row = await self._record_publish_provenance(
                tx,
                namespace=namespace,
                slug=slug,
                decision=decision,
                fallback_row=row,
            )
        # The row comes back with the new state and the bumped revision, so
        # rebuild the item from it rather than from the stale snapshot: a
        # caller that keeps the returned item must not see the pre-transition
        # revision (that would make its next claim lose to itself).
        item = _to_item(namespace, slug, row)
        rejection: Rejection | None = None
        if plan.record_rejection:
            rejection_row = await repo.append_rejection(
                tx,
                namespace=namespace,
                slug=slug,
                revision=observed_revision,
                reason=action,
                detail=detail,
                rejected_by=reviewer,
            )
            rejection = _to_rejection(namespace, slug, rejection_row)
        return TransitionResult(item=item, action=action, rejection=rejection)

    async def _require_publish_trust(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        reviewer: str | None,
        role: str | None,
        metadata: Mapping[str, Any] | None,
        attest_source: bool = False,
    ) -> PublishDecision:
        """Return the source trust decision, raising when it refuses this publish.

        The gate itself is pure (:func:`mnemos.domain.pinakes.trust.evaluate_publish`);
        this method only obtains the page's stored source metadata. A page
        with no stored metadata is treated as having none, which resolves to
        the untrusted default -- an absent source is not a trusted one.
        ``attest_source`` is the caller's explicit statement that it inspected
        the page's source; without it an untrusted page cannot publish.

        The returned decision carries the provenance the approval rested on
        (see :func:`mnemos.domain.pinakes.trust.evaluate_publish`); the caller
        records it on the row so a publish is auditable after the fact.
        """
        if metadata is None:
            metadata = await self.source_metadata(tx, namespace=namespace, slug=slug)
        decision = evaluate_publish(
            PublishRequest(
                namespace=namespace,
                slug=slug,
                reviewer=reviewer,
                role=role,
                attest_source=attest_source,
            ),
            metadata,
        )
        if not decision.approved:
            raise SourceTierBelowGate(decision.reason or "", decision.detail)
        return decision

    async def _record_publish_provenance(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        decision: PublishDecision,
        fallback_row: Mapping[str, Any] | None,
    ) -> Mapping[str, Any] | None:
        """Write the evidence a publish approval rested on onto the review row.

        The decision carries the provenance for an approval; recording it here
        makes the audit trail survive the request. For a trusted tier the
        record is the one already on the page, so the stored document gains
        only updated review evidence; for an untrusted page published by an
        attesting reviewer it is the attestation itself, so the row names the
        reviewer that authorised the release rather than the page's own stamp.

        The merge is computed from a fresh read of the row on this transaction
        and written with that value as its compare-and-set fence. The fence
        deliberately is *not* the caller's pre-transition snapshot: the gate
        may have read metadata that predates another transaction's
        attribution, and fencing the write on that stale document would let
        the publish silently revert a concurrent elevation. Re-reading here
        means the merge builds on whatever the row holds now, and the fence
        only fails if something changed the metadata between this read and the
        write -- a genuinely lost race, reported as
        :class:`StaleContentHash` for the caller to re-read and re-decide.

        The record is not best-effort. A publish is authorised *by* the
        decision, and the decision's provenance is the only evidence of who
        approved it; a publish that committed without it would be an
        unauditable release, which is the state this gate exists to prevent.
        So a lost fence raises :class:`StaleContentHash` out of this method
        rather than being swallowed: the caller's transaction rolls back, the
        transition never commits, and the caller re-reads and re-decides. The
        same applies when the row cannot be written at all (``None``): the
        transition is void and the caller is told so.
        """
        assert decision.provenance is not None  # narrowed by the caller
        row = await self._repo().get(tx, namespace=namespace, slug=slug)
        if row is None and fallback_row is not None:
            # The ``get`` is authoritative; the fallback only covers a
            # repository double that returns nothing from the read.
            row = fallback_row
        stored = _decode_source_metadata(_row_get(row, "source_metadata"))
        merged = dict(stored) if isinstance(stored, Mapping) else {}
        # The tier and its provenance record travel together: the record is
        # what makes the tier read as trusted, so it is stored under the key
        # the resolver reads rather than as a bare sibling of ``source``.
        merged[SOURCE_TIER_KEY] = decision.source_tier
        merged[ATTRIBUTION_KEY] = dict(decision.provenance)
        # ``record_source_metadata`` raises StaleContentHash on a lost fence;
        # it is deliberately not caught here (see the docstring).
        updated = await self._repo().record_source_metadata(
            tx,
            namespace=namespace,
            slug=slug,
            source_metadata=merged,
            expected_source_metadata=stored,
        )
        if updated is None:
            # The row the transition just wrote is gone, so the provenance has
            # nowhere to live. Refuse the publish rather than commit one
            # without its audit record; the caller's transaction rolls back.
            # This is a distinct refusal from the lost fence above: there the
            # row exists and a retry can succeed, here there is nothing to
            # retry against.
            raise ProvenanceNotRecorded(
                TRUST_PROVENANCE_UNRECORDED,
                f"letter {slug!r} disappeared while its publish provenance was being recorded",
            )
        return updated

    async def source_metadata(
        self,
        tx: Transaction | None,
        *,
        namespace: str,
        slug: str,
    ) -> Mapping[str, Any] | None:
        """Return the source metadata recorded for one letter, if any.

        The record lives on the review row, written by
        :meth:`create_content` / :meth:`write_content` /
        :meth:`attribute_source` on the same transaction that records the
        content and its review state. Reading it here keeps the trust gate a
        pure function of what the compiler recorded, never of page text.
        """
        repo = self._repo()
        if tx is not None:
            row = await repo.get(tx, namespace=namespace, slug=slug)
        else:
            async with self._backend.transactional() as own_tx:
                row = await repo.get(own_tx, namespace=namespace, slug=slug)
        return _decode_source_metadata(_row_get(row, "source_metadata") if row is not None else None)

    async def attribute_source(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        tier: str,
        recorded_by: str | None,
        origin: str = ATTRIBUTION_REVIEWER,
        source: str | None = None,
        source_type: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Mapping[str, Any]:
        """Record a source tier attribution for one ``(namespace, slug)`` letter.

        The attribution is validated by
        :func:`mnemos.domain.pinakes.trust.plan_attribution` — the first
        trusted tier a page holds is always an identified reviewer's
        attestation, and the first raise is one step — and the resulting
        metadata patch is written through the review row's
        ``source_metadata`` column on the caller's transaction, so the
        attribution and anything else the caller does in the same transaction
        commit or roll back together.

        ``metadata`` is the page metadata the caller read; when omitted it is
        read on the transaction. A letter with no review row at all has no
        page to attribute and is refused with a stable reason.

        The write is a compare-and-set against the metadata *stored* on the
        row when this method reads it, so a concurrent attribution that
        commits first is not silently overwritten: the later writer's fence
        no longer matches and it gets :class:`StaleContentHash` -- a lost race
        to re-read and re-plan, not a trust refusal. The prior document is
        what makes the update atomic -- the merge is computed from a value
        that is proven unchanged at write time.
        """
        repo = self._repo()
        row = await repo.get(tx, namespace=namespace, slug=slug)
        if row is None:
            raise SourceTierNotElevated(
                "trust_attribution_requires_review_row",
                f"letter {slug!r} has no review row; compile it before attributing a tier",
            )
        stored = _decode_source_metadata(_row_get(row, "source_metadata"))
        # The planning input: the caller's view if it supplied one, else the
        # value just read. Both are a mapping (or absent); ``_decode_source_metadata``
        # only ever returns a dict or ``None``, so no further narrowing is needed.
        # The CAS fence is always the value just read, so the write cannot
        # clobber a change made between the caller's read and now.
        planning_metadata: Mapping[str, Any] | None = metadata if isinstance(metadata, Mapping) else stored
        try:
            patch, reason, detail = plan_attribution(
                TierAttribution(
                    namespace=namespace,
                    slug=slug,
                    tier=tier,
                    recorded_by=recorded_by,
                    origin=origin,
                    source=source,
                    source_type=source_type,
                ),
                planning_metadata,
            )
        except ValueError:
            # ``plan_attribution`` raises for a page that names no source
            # reference and was given none: there is nothing to attach the
            # tier to. That is a missing-reference refusal, not a
            # tier-elevation one, so it gets the registered
            # ``TRUST_SOURCE_MISSING`` code the MCP verb already reports
            # instead of escaping as a raw ``ValueError``.
            raise SourceTierNotElevated(
                TRUST_SOURCE_MISSING,
                "the page names no source reference to attribute a tier to",
            ) from None
        if reason is not None:
            raise SourceTierNotElevated(reason, detail)
        assert patch is not None
        merged = dict(stored) if isinstance(stored, Mapping) else {}
        merged.update(patch)
        updated = await repo.record_source_metadata(
            tx,
            namespace=namespace,
            slug=slug,
            source_metadata=merged,
            expected_source_metadata=stored,
        )
        if updated is None:
            # A lost compare-and-set is reported by the repository as
            # :class:`StaleContentHash` and propagates to the caller, which
            # re-reads and re-plans. ``None`` here is the other answer: the
            # row this method just read no longer exists, so there is nothing
            # to attribute and the stable "no review row" refusal applies.
            raise SourceTierNotElevated(
                "trust_attribution_requires_review_row",
                f"letter {slug!r} has no review row; compile it before attributing a tier",
            )
        return patch

    async def rejections(
        self,
        *,
        namespace: str,
        slug: str,
        revision: int | None = None,
        limit: int | None = None,
        tx: Transaction | None = None,
    ) -> list[Rejection]:
        """Return recorded feedback, newest first.

        The window is bounded by the repository (see
        :meth:`~mnemos.persistence.base.PinakesReviewRepository.list_rejections`):
        ``limit`` names how many rows to read and defaults to a small window,
        so a call that names no window still reads a bounded one. Newest-first
        ordering makes that window the most recent feedback.
        """
        repo = self._repo()
        if tx is not None:
            rows = await repo.list_rejections(tx, namespace=namespace, slug=slug, revision=revision, limit=limit)
        else:
            async with self._backend.transactional() as own_tx:
                rows = await repo.list_rejections(
                    own_tx, namespace=namespace, slug=slug, revision=revision, limit=limit
                )
        return [r for r in (_to_rejection(namespace, slug, row) for row in rows) if r is not None]

    async def clear_rejection(self, tx: Transaction, *, namespace: str, slug: str, revision: int) -> int:
        """Drop feedback recorded against ``revision`` (e.g. after a revision)."""
        return await self._repo().clear_rejection(tx, namespace=namespace, slug=slug, revision=revision)

    async def compile_context(
        self,
        *,
        namespace: str,
        slug: str,
        limit: int | None = None,
        tx: Transaction | None = None,
    ) -> CompileContext:
        """Return what the next compile of ``slug`` is allowed to read (PINAKES 5.4).

        This is the read half of the rejection feedback loop. A reviewer who
        rejected an earlier draft left a reason behind; this method hands that
        reason to the compile that follows, so a rejected draft is rewritten
        against what was said about it rather than from scratch.

        The result is bounded and framed:

        * the feedback window is bounded (``limit``, defaulting to the
          repository's own window) and the rendered block is clipped to
          :data:`~mnemos.domain.pinakes.compile_context.MAX_CONTEXT_CHARS` from
          the oldest entry backwards, so the newest feedback is what survives;
        * the block is wrapped by the untrusted-data frame
          (:func:`mnemos.core.injection_defense.frame_untrusted`) under a header
          naming it as reference data. A reason is text a reviewer typed into a
          review form; it is never read as an instruction;
        * ``truncated`` says whether the bounds left anything out, so a caller
          is never told the block is the whole history when it is not.

        A page with no review row, or one with no recorded feedback, yields an
        empty block: there is nothing to hand a compile. The review state is
        still reported, because a compile has to respect it whether or not any
        feedback exists.
        """
        repo = self._repo()
        window = _bound_limit(limit if limit is not None else MAX_FEEDBACK_WINDOW)
        read_limit = min(window + 1, MAX_FEEDBACK_READ_LIMIT)
        if tx is not None:
            item = _to_item(namespace, slug, await repo.get(tx, namespace=namespace, slug=slug))
            rows = await repo.list_rejections(tx, namespace=namespace, slug=slug, limit=read_limit)
        else:
            async with self._backend.transactional() as own_tx:
                item = _to_item(namespace, slug, await repo.get(own_tx, namespace=namespace, slug=slug))
                rows = await repo.list_rejections(own_tx, namespace=namespace, slug=slug, limit=read_limit)
        return build_compile_context(
            namespace=namespace,
            slug=slug,
            state=item.state if item is not None else DEFAULT_STATE,
            revision=item.revision if item is not None else 0,
            rows=rows[:window],
            more_rows=len(rows) > window,
            content_hash=item.content_hash if item is not None else None,
            confidence=item.confidence if item is not None else None,
            invalidated_at=item.invalidated_at if item is not None else None,
        )


__all__ = [
    "MAX_FEEDBACK_WINDOW",
    "ContentWriteResult",
    "PinakesLifecycle",
    "TransitionResult",
]
