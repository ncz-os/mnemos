"""PINAKES review lifecycle: content-hash fence, transitions, feedback.

Covers the roadmap P3 lifecycle end to end against the SQLite engine, which
is the one engine available without a live database on the test host:

* a stale compile cannot overwrite a manual edit, and a write to a letter
  that already exists must carry the hash it was compiled against (a first
  creation is its own path);
* a content write claims the exact row version the writer read, so a
  concurrent verify or publish cannot be overwritten by a write prepared
  before it;
* only valid, authorised transitions apply — publication requires a
  verification first — and an invalid publish is refused with a stable reason
  code;
* a publish that carries no score is judged against the stored score, so the
  initial default cannot publish;
* accepted transitions and recorded feedback survive a process restart;
* a zero confidence score survives the storage round trip instead of being
  reset to the default.

The same adapter body serves all six engines; the SQL it renders is assertable
without a live server, so the cross-engine SQL is covered by
``test_worker_lifecycle_*`` and the schema parity by the migration files.
Behaviour that needs a live Postgres/Oracle/Db2/MySQL/MariaDB server cannot run
here and is not claimed.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from mnemos.domain.pinakes.lifecycle import PinakesLifecycle
from mnemos.domain.pinakes.review import (
    DEFAULT_INITIAL_CONFIDENCE,
    DEFAULT_STATE,
    PUBLISH_CONFIDENCE_FLOOR,
    InvalidPublishTransition,
    StaleContentHash,
    hash_matches,
)
from mnemos.persistence.sqlite import SqliteBackend

NS = "corpus"
SLUG = "guides/onboarding"

#: Every letter in this file is compiled from a source a reviewer already
#: attested as ``internal``, so the P5 publish trust gate
#: (:mod:`mnemos.domain.pinakes.trust`) is satisfied and these tests exercise
#: the review state machine rather than the trust gate. The gate's own
#: behaviour -- including the hostile case where a page is *not* trusted -- is
#: covered by ``test_pinakes_source_trust_gate``. Without this stamp every
#: publish here would be refused by the gate, which would make these
#: state-machine tests pass for the wrong reason.
TRUSTED_SOURCE = {
    "source": "raw/handbook.md",
    "source_type": "note",
    "source_tier": "internal",
    "source_tier_attribution": {
        "source": "raw/handbook.md",
        "tier": "internal",
        "recorded_by": "rev",
        "origin": "reviewer",
    },
}


async def _with_lifecycle(tmp_path, body):
    """Open a SQLite backend, build a lifecycle over it, run ``body``."""
    backend = SqliteBackend(tmp_path / "pinakes-review.db", SimpleNamespace())
    await backend.open()
    try:
        return await body(PinakesLifecycle.from_backend(backend), backend)
    finally:
        await backend.close()


def _run(tmp_path, body):
    return asyncio.run(_with_lifecycle(tmp_path, body))


async def _create(lifecycle, backend, content_hash, confidence=None):
    async with backend.transactional() as tx:
        return await lifecycle.create_content(
            tx,
            namespace=NS,
            slug=SLUG,
            content_hash=content_hash,
            confidence=confidence,
            source_metadata=TRUSTED_SOURCE,
        )


async def _write(lifecycle, backend, content_hash, expected, confidence=None):
    async with backend.transactional() as tx:
        return await lifecycle.write_content(
            tx,
            namespace=NS,
            slug=SLUG,
            content_hash=content_hash,
            expected_content_hash=expected,
            confidence=confidence,
            source_metadata=TRUSTED_SOURCE,
        )


async def _edit(lifecycle, backend, content_hash, expected=None):
    async with backend.transactional() as tx:
        return await lifecycle.submit_edit(
            tx,
            namespace=NS,
            slug=SLUG,
            content_hash=content_hash,
            expected_content_hash=expected,
        )


async def _transition(lifecycle, backend, action, *, observed_revision=None, **kwargs):
    async with backend.transactional() as tx:
        if observed_revision is None:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
            observed_revision = item.revision if item is not None else 0
        return await lifecycle.transition(
            tx, namespace=NS, slug=SLUG, action=action, observed_revision=observed_revision, **kwargs
        )


# ── hand-edit fence ────────────────────────────────────────────────────────


def test_stale_compile_with_expected_hash_cannot_replace_manual_edit(tmp_path):
    """A compile carrying the old hash is refused after a hand edit."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _edit(lifecycle, backend, "hand", expected="h1")
        with pytest.raises(StaleContentHash):
            await _write(lifecycle, backend, "stale", expected="h1")
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "hand"

    _run(tmp_path, body)


def test_published_content_is_frozen_for_automated_writes(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")
        with pytest.raises(InvalidPublishTransition) as excinfo:
            await _write(lifecycle, backend, "hx", expected="h1")
        assert excinfo.value.reason == "manual_edit_protected"

    _run(tmp_path, body)


# ── transitions ────────────────────────────────────────────────────────────


def test_invalid_publish_role_is_refused(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        with pytest.raises(InvalidPublishTransition) as excinfo:
            await _transition(lifecycle, backend, "publish", role="viewer", confidence=0.9, reviewer="viewer")
        assert excinfo.value.reason == "not_authorized"

    _run(tmp_path, body)


def test_publish_below_confidence_floor_is_refused(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        with pytest.raises(InvalidPublishTransition) as excinfo:
            await _transition(
                lifecycle,
                backend,
                "publish",
                role="editor",
                confidence=PUBLISH_CONFIDENCE_FLOOR - 0.1,
                reviewer="rev",
            )
        assert excinfo.value.reason == "publish_low_confidence"

    _run(tmp_path, body)


def test_retract_with_confidence_writes_every_set_column(tmp_path):
    """A retract updates state, reviewer, timestamp, confidence and invalidation.

    The SET clause grows with the optional columns, so this pins the widest
    branch: none of them may be dropped or shifted onto another column.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1", confidence=0.5)
        await _transition(lifecycle, backend, "verify", reviewer="rev", confidence=0.9)
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")

        retracted = await _transition(lifecycle, backend, "retract", reviewer="rev", confidence=0.25)
        assert retracted.item.state == "draft"
        assert retracted.item.confidence == 0.25
        assert retracted.item.reviewer == "rev"
        assert retracted.item.invalidated_at is not None

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "draft"
        assert item.confidence == 0.25
        assert item.reviewer == "rev"
        assert item.invalidated_at is not None

    _run(tmp_path, body)


def test_verify_publish_reject_cycle_records_feedback(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        verified = await _transition(lifecycle, backend, "verify", reviewer="rev")
        assert verified.item.state == "verified"
        published = await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")
        assert published.item.state == "published"

        revised = await _transition(lifecycle, backend, "revise", reviewer="rev")
        assert revised.item.state == "draft"
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        rejected = await _transition(lifecycle, backend, "reject", reviewer="rev", detail="needs a citation")
        assert rejected.item.state == "draft"
        assert rejected.rejection is not None
        assert rejected.rejection.detail == "needs a citation"

        async with backend.transactional() as tx:
            feedback = await lifecycle.rejections(tx=tx, namespace=NS, slug=SLUG, revision=rejected.rejection.revision)
        assert [r.detail for r in feedback] == ["needs a citation"]

    _run(tmp_path, body)


def test_transition_on_missing_letter_is_refused(tmp_path):
    async def body(lifecycle, backend):
        with pytest.raises(InvalidPublishTransition):
            await _transition(lifecycle, backend, "verify", reviewer="rev")

    _run(tmp_path, body)


def test_lost_transition_claim_writes_nothing(tmp_path):
    """A second claim on the same revision cannot apply the same transition."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        repo = backend.pinakes_review
        async with backend.transactional() as tx:
            first = await repo.transition(
                tx,
                namespace=NS,
                slug=SLUG,
                expected_state="draft",
                target_state="verified",
                expected_revision=item.revision,
            )
            second = await repo.transition(
                tx,
                namespace=NS,
                slug=SLUG,
                expected_state="draft",
                target_state="verified",
                expected_revision=item.revision,
            )
        assert first is not None
        assert second is None

    _run(tmp_path, body)


# ── durability + confidence ────────────────────────────────────────────────


def test_accepted_transition_survives_restart(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")

    _run(tmp_path, body)

    async def check(lifecycle, backend):
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "published"
        assert item.confidence == pytest.approx(0.9)
        assert item.reviewer == "rev"

    _run(tmp_path, check)


def test_zero_confidence_survives_the_storage_round_trip(tmp_path):
    """A stored ``0.0`` is a real score, not a missing value."""

    async def body(lifecycle, backend):
        written = await _create(lifecycle, backend, "h1", confidence=0.0)
        assert written.item.confidence == 0.0
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.confidence == 0.0

    _run(tmp_path, body)


def test_submit_edit_originates_a_letter_with_no_prior_row(tmp_path):
    """The first hand edit of a new slug creates the row instead of failing.

    There is no current row, so no fence can apply and the author owns the
    first revision.
    """

    async def body(lifecycle, backend):
        started = await _edit(lifecycle, backend, "hand", expected=None)
        assert started.created is True
        assert started.item.state == DEFAULT_STATE
        assert started.item.revision == 1
        assert started.item.content_hash == "hand"

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "hand"

    _run(tmp_path, body)


def test_first_creation_is_its_own_path_and_takes_no_expected_hash(tmp_path):
    """A first creation does not claim a prior hash, so it takes none.

    ``create_content`` is the explicit first-creation path: an absent row is
    created in draft at revision 1. A write that claims a prior hash is not a
    creation, so it is not silently accepted as one.
    """

    async def body(lifecycle, backend):
        result = await _create(lifecycle, backend, "h1")
        assert result.created is True
        assert result.item.state == DEFAULT_STATE
        assert result.item.revision == 1
        assert result.item.content_hash == "h1"

        # ``write_content`` is for an existing letter; on an absent row the
        # writer's claim has nothing to match, so it is a stale write. (A
        # fresh slug, because the create above already filed this one.)
        async with backend.transactional() as tx:
            with pytest.raises(StaleContentHash):
                await lifecycle.write_content(
                    tx,
                    namespace=NS,
                    slug="guides/absent",
                    content_hash="h2",
                    expected_content_hash="h1",
                )

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "h1"
        assert item.revision == 1

    _run(tmp_path, body)


def test_write_content_on_an_existing_letter_requires_an_expected_hash(tmp_path):
    """Omitting the hash is refused, not treated as "whatever is stored".

    ``expected_content_hash`` used to default to ``None``, and a ``None``
    fence accepted any stored hash — so a compiler that omitted it could
    overwrite a manual edit. The lifecycle and the adapter now both refuse a
    write over an existing row that names no hash.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _edit(lifecycle, backend, "hand", expected="h1")

        with pytest.raises(ValueError):
            async with backend.transactional() as tx:
                await lifecycle.write_content(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="compiled",
                    expected_content_hash=None,
                )

        repo = backend.pinakes_review
        with pytest.raises(ValueError):
            async with backend.transactional() as tx:
                await repo.record_content_write(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="compiled",
                    expected_content_hash=None,
                )

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "hand"

    _run(tmp_path, body)


def test_mismatched_expected_hash_is_refused_and_writes_nothing(tmp_path):
    """A hash that is not the stored one is a stale write on both paths."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        with pytest.raises(StaleContentHash):
            await _write(lifecycle, backend, "h2", expected="h0")
        with pytest.raises(StaleContentHash):
            await _edit(lifecycle, backend, "h2", expected="h0")

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "h1"
        assert item.revision == 1

    _run(tmp_path, body)


def test_absent_row_and_absent_fence_do_not_raise(tmp_path):
    """A missing row or fence is a no-op fence, never an attribute error.

    ``hash_matches`` is the pure question "does this claimed hash equal the
    item's hash"; the lifecycle enforces a stricter rule (a write over an
    existing row must carry a hash) and no longer relies on its relaxation.
    """

    async def body(lifecycle, backend):
        async with backend.transactional() as tx:
            assert await lifecycle.get(tx=tx, namespace=NS, slug=SLUG) is None

        item = (await _create(lifecycle, backend, "h1")).item

        assert hash_matches(None, None) is True
        assert hash_matches(None, "anything") is True
        assert hash_matches(item, None) is True
        assert hash_matches(item, "h1") is True
        assert hash_matches(item, "h2") is False

    _run(tmp_path, body)


def test_concurrent_first_compile_is_a_lost_claim_not_an_overwrite(tmp_path):
    """A creator that loses the insert race must not replace the winner.

    Two compilers see no row and both insert. The loser's conflict-safe
    insert changes no row, which is a lost claim: it did not read the row
    that won, so it may not overwrite it.
    """

    async def body(lifecycle, backend):
        repo = backend.pinakes_review
        real_get = type(repo).get
        seen = {"calls": 0}

        async def first_read_misses(self, tx, **kwargs):
            seen["calls"] += 1
            if seen["calls"] == 1:
                return None  # this writer believes it is first
            return await real_get(self, tx, **kwargs)

        # A competing creator commits the row before this writer inserts.
        async with backend.transactional() as tx:
            await tx.conn.execute(
                "INSERT INTO pinakes_review "
                "(namespace, slug, state, content_hash, confidence, revision, "
                "reviewer, invalidated_at, updated_at) "
                "VALUES (?, ?, 'draft', 'winner', 0.5, 1, NULL, NULL, CURRENT_TIMESTAMP)",
                (NS, SLUG),
            )

        type(repo).get = first_read_misses
        try:
            with pytest.raises(StaleContentHash):
                async with backend.transactional() as tx:
                    await repo.record_content_write(
                        tx,
                        namespace=NS,
                        slug=SLUG,
                        content_hash="loser",
                        expected_content_hash=None,
                        create_only=True,
                    )
        finally:
            type(repo).get = real_get

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.content_hash == "winner"
        assert item.revision == 1
        assert item.state == "draft"

    _run(tmp_path, body)


def test_content_write_prepared_before_a_verify_loses_the_claim(tmp_path):
    """A concurrent verify is detected even though the hash does not change.

    A write that read the row before a reviewer verified it carries the same
    ``content_hash``; only the observed state and revision distinguish the
    row it read from the row the verify produced. The write must lose the
    compare-and-set, not reset the verified row to draft or stamp it stale.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        async with backend.transactional() as tx:
            observed = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)

        # The reviewer verifies between the writer's read and its write.
        await _transition(lifecycle, backend, "verify", reviewer="rev")

        repo = backend.pinakes_review
        with pytest.raises(StaleContentHash):
            async with backend.transactional() as tx:
                await repo.record_content_write(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="h2",
                    expected_content_hash=observed.content_hash,
                    state="draft",
                    invalidate=True,
                    expected_state=observed.state,
                    expected_revision=observed.revision,
                )

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "verified"
        assert item.content_hash == "h1"
        assert item.invalidated_at is None

        # The lifecycle path reads the row itself, so it sees the verify and
        # returns the verified row to draft as an unreviewed revision. The
        # marker is set because reviewed content was replaced.
        rewritten = await _write(lifecycle, backend, "h2", expected="h1")
        assert rewritten.item.state == DEFAULT_STATE
        assert rewritten.item.invalidated_at is not None

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == DEFAULT_STATE
        assert item.revision == 3

    _run(tmp_path, body)


def test_content_write_prepared_before_a_publish_cannot_unfreeze_the_letter(tmp_path):
    """A write prepared on a draft cannot overwrite the published fence.

    The concurrent publish changed the state and the revision but not the
    hash; the write's stale view says "draft", so without the state and
    revision predicates it would move the published letter back to draft.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        async with backend.transactional() as tx:
            observed = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")

        repo = backend.pinakes_review
        with pytest.raises(StaleContentHash):
            async with backend.transactional() as tx:
                await repo.record_content_write(
                    tx,
                    namespace=NS,
                    slug=SLUG,
                    content_hash="h2",
                    expected_content_hash=observed.content_hash,
                    expected_state=observed.state,
                    expected_revision=observed.revision,
                )

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "published"
        assert item.content_hash == "h1"

    _run(tmp_path, body)


def test_stale_content_hash_is_one_type_on_both_import_paths():
    """The domain name and the storage name must catch the same exception.

    The adapter raises the persistence class. If the domain module declared
    its own, a caller catching the domain name would silently miss it.
    """

    from mnemos.persistence.base import StaleContentHash as storage_class

    assert StaleContentHash is storage_class
    assert StaleContentHash("x").reason == "x"


def test_missing_confidence_column_falls_back_to_the_default(tmp_path):
    """Only an absent value takes the default, so the two cases stay distinct."""

    from mnemos.domain.pinakes.lifecycle import _confidence_from_row

    assert _confidence_from_row(None) == DEFAULT_INITIAL_CONFIDENCE
    assert _confidence_from_row(0.0) == 0.0
    assert _confidence_from_row(1.0) == 1.0


# ── lifecycle defects fixed in the completion round ────────────────────────


def test_content_write_returns_a_letter_to_draft(tmp_path):
    """Replacing verified or published content is a new, unverified revision.

    Keeping the old state would let a compiler overwrite reviewed content and
    leave the row labelled ``verified``; the write therefore returns the row
    to ``draft`` and stamps ``invalidated_at``.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")

        rewritten = await _write(lifecycle, backend, "h2", expected="h1")
        assert rewritten.item.state == DEFAULT_STATE
        assert rewritten.item.invalidated_at is not None
        assert rewritten.item.revision == 3  # create, verify, rewrite

        # The replaced content has to be verified again before it publishes,
        # so an automated writer cannot carry an old review forward.
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        published = await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")
        assert published.item.state == "published"

    _run(tmp_path, body)


def test_published_letter_is_fenced_until_revised(tmp_path):
    """An automated write cannot pass a published letter without ``revise``."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")
        with pytest.raises(InvalidPublishTransition):
            await _write(lifecycle, backend, "h2", expected="h1")

        # ``revise`` returns the letter to draft, then the compiler may
        # replace the content; the original hash is still the fence.
        await _transition(lifecycle, backend, "revise", reviewer="rev")
        rewritten = await _write(lifecycle, backend, "h2", expected="h1")
        assert rewritten.item.state == DEFAULT_STATE
        assert rewritten.item.content_hash == "h2"

    _run(tmp_path, body)


def test_revise_results_carry_the_new_revision(tmp_path):
    """A returned transition result describes the row after the claim.

    Reporting the pre-transition revision would make a caller's next
    transition lose to itself.
    """

    async def body(lifecycle, backend):
        first = await _create(lifecycle, backend, "h1")
        assert first.item.revision == 1

        verified = await _transition(lifecycle, backend, "verify", reviewer="rev")
        assert verified.item.revision == 2

        published = await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")
        assert published.item.revision == 3

        async with backend.transactional() as tx:
            stored = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert stored.revision == published.item.revision
        assert stored.state == published.item.state

    _run(tmp_path, body)


def test_publish_below_floor_reports_a_listed_reason_code(tmp_path):
    """Every refusal reason is a member of ``REVIEW_REASONS``."""

    from mnemos.domain.pinakes.review import REVIEW_REASONS

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        with pytest.raises(InvalidPublishTransition) as refused:
            await _transition(
                lifecycle,
                backend,
                "publish",
                role="editor",
                confidence=PUBLISH_CONFIDENCE_FLOOR - 0.01,
                reviewer="rev",
            )
        assert refused.value.reason in REVIEW_REASONS

    _run(tmp_path, body)


def test_rejection_feedback_is_scoped_to_its_revision(tmp_path):
    """A later revision does not inherit feedback recorded against an earlier one."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        rejected = await _transition(lifecycle, backend, "reject", reviewer="rev", detail="missing source")
        assert rejected.rejection.revision == 2  # the revision it judged

        written = await _write(lifecycle, backend, "h2", expected="h1")
        new_revision = written.item.revision
        async with backend.transactional() as tx:
            current = await lifecycle.rejections(tx=tx, namespace=NS, slug=SLUG, revision=new_revision)
            earlier = await lifecycle.rejections(tx=tx, namespace=NS, slug=SLUG, revision=rejected.rejection.revision)
        assert current == []
        assert [r.detail for r in earlier] == ["missing source"]

    _run(tmp_path, body)


def test_stale_row_is_fenced_until_verified_again(tmp_path):
    """A row whose content was replaced is marked stale but stays writable."""

    from mnemos.domain.pinakes.review import is_fenced_for_automated_write

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        stale = await _write(lifecycle, backend, "h2", expected="h1")

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.invalidated_at is not None
        assert stale.item.state == DEFAULT_STATE
        assert is_fenced_for_automated_write(item) is False

        verified = await _transition(lifecycle, backend, "verify", reviewer="rev")
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert verified.item.state == "verified"
        # A verification re-attests to the content the marker said was
        # unreviewed, so it clears the marker.
        assert item.invalidated_at is None
        assert verified.item.invalidated_at is None
        # The stale marker is advisory either way: only ``published`` freezes
        # a letter, so a verified row is writable again.
        assert is_fenced_for_automated_write(item) is False

    _run(tmp_path, body)


# ── publish confidence resolution, the verified-publish path, and markers ──


def test_publish_without_a_supplied_score_is_judged_on_the_stored_score(tmp_path):
    """A silent publish is checked against the score the letter already has.

    A letter filed with no explicit confidence carries
    ``DEFAULT_INITIAL_CONFIDENCE`` (0.5), below the publish floor. Omitting the
    score must not bypass the floor: the stored score is the one in effect.
    """

    from mnemos.domain.pinakes.review import DEFAULT_INITIAL_CONFIDENCE

    async def body(lifecycle, backend):
        created = await _create(lifecycle, backend, "h1")
        assert created.item.confidence == DEFAULT_INITIAL_CONFIDENCE
        await _transition(lifecycle, backend, "verify", reviewer="rev")

        with pytest.raises(InvalidPublishTransition) as refused:
            await _transition(lifecycle, backend, "publish", role="editor", reviewer="rev")
        assert refused.value.reason == "publish_low_confidence"

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "verified"
        assert item.revision == 2

    _run(tmp_path, body)


def test_publish_without_a_supplied_score_keeps_a_scored_letter(tmp_path):
    """A verified letter already at or above the floor may publish silently.

    The floor is applied to the stored score, and the plan writes that score
    back, so the row is never left with a value that was not judged.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1", confidence=0.8)
        await _transition(lifecycle, backend, "verify", reviewer="rev")

        published = await _transition(lifecycle, backend, "publish", role="editor", reviewer="rev")
        assert published.item.state == "published"
        assert published.item.confidence == pytest.approx(0.8)

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "published"
        assert item.confidence == pytest.approx(0.8)

    _run(tmp_path, body)


def test_plan_transition_enforces_the_floor_on_the_resolved_score():
    """The pure planner applies the floor to supplied or stored score alike."""

    from mnemos.domain.pinakes.review import (
        PUBLISH_ROLE,
        REVIEW_PUBLISH_LOW_CONFIDENCE,
        REVIEW_TRANSITION_REJECTED,
        plan_transition,
    )

    # No supplied score and no stored score: nothing to judge, so no publish.
    refused = plan_transition("verified", "publish", role=PUBLISH_ROLE, current_confidence=None)
    assert refused.accepted is False
    assert refused.rejection_reason == REVIEW_PUBLISH_LOW_CONFIDENCE

    # The stored default is below the floor.
    refused = plan_transition("verified", "publish", role=PUBLISH_ROLE, current_confidence=0.5)
    assert refused.accepted is False
    assert refused.rejection_reason == REVIEW_PUBLISH_LOW_CONFIDENCE

    # A stored score at the floor publishes and is written back.
    accepted = plan_transition("verified", "publish", role=PUBLISH_ROLE, current_confidence=PUBLISH_CONFIDENCE_FLOOR)
    assert accepted.accepted is True
    assert accepted.confidence == pytest.approx(PUBLISH_CONFIDENCE_FLOOR)

    # A supplied score overrides the stored one, and is judged as supplied.
    accepted = plan_transition("verified", "publish", role=PUBLISH_ROLE, confidence=0.95, current_confidence=0.1)
    assert accepted.accepted is True
    assert accepted.confidence == pytest.approx(0.95)

    # A draft can never publish, with or without a score.
    refused = plan_transition("draft", "publish", role=PUBLISH_ROLE, confidence=0.99)
    assert refused.accepted is False
    assert refused.rejection_reason == REVIEW_TRANSITION_REJECTED


def test_publication_requires_verification_first(tmp_path):
    """``draft -> publish`` is not a transition; ``draft -> verify`` is.

    The lifecycle is documented (and shipped in the review tables) as
    ``draft`` -> ``verified`` -> ``published``. A letter still in draft is
    refused publication however high its score, so the review step cannot be
    skipped.
    """

    from mnemos.domain.pinakes.review import ALLOWED_TRANSITIONS

    assert ("draft", "publish") not in ALLOWED_TRANSITIONS

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1", confidence=0.99)
        with pytest.raises(InvalidPublishTransition) as refused:
            await _transition(lifecycle, backend, "publish", role="editor", reviewer="rev")
        assert refused.value.reason == "transition_rejected"

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == "draft"

        # With the verification performed, the same publish succeeds.
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        published = await _transition(lifecycle, backend, "publish", role="editor", reviewer="rev")
        assert published.item.state == "published"

    _run(tmp_path, body)


def test_manual_edit_of_reviewed_content_stamps_invalidated_at(tmp_path):
    """A hand edit of verified or published content is visibly unreviewed.

    Moving reviewed content back to draft without the marker would make the
    edit look like content the past review still covers.
    """

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")

        edited = await _edit(lifecycle, backend, "hand", expected="h1")
        assert edited.item.state == DEFAULT_STATE
        assert edited.item.invalidated_at is not None
        assert edited.item.content_hash == "hand"

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state == DEFAULT_STATE
        assert item.invalidated_at is not None

        # The later verification is what clears the marker.
        verified = await _transition(lifecycle, backend, "verify", reviewer="rev")
        assert verified.item.state == "verified"
        assert verified.item.invalidated_at is None

        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.invalidated_at is None

    _run(tmp_path, body)


def test_manual_edit_of_published_content_stamps_invalidated_at(tmp_path):
    """A hand edit is the one writer that may replace published content."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        await _transition(lifecycle, backend, "verify", reviewer="rev")
        await _transition(lifecycle, backend, "publish", role="editor", confidence=0.9, reviewer="rev")

        edited = await _edit(lifecycle, backend, "hand", expected="h1")
        assert edited.item.state == DEFAULT_STATE
        assert edited.item.invalidated_at is not None
        assert edited.item.content_hash == "hand"

    _run(tmp_path, body)


def test_manual_edit_of_unreviewed_content_leaves_the_marker_alone(tmp_path):
    """A draft that was never reviewed has nothing to invalidate."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        edited = await _edit(lifecycle, backend, "hand", expected="h1")
        assert edited.item.state == DEFAULT_STATE
        assert edited.item.invalidated_at is None

    _run(tmp_path, body)


# ── observed revision and confidence on content change ─────────────────────


def test_transition_with_a_stale_observed_revision_loses_the_claim(tmp_path):
    """A reviewer who judged an older revision cannot verify the newer one."""

    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        async with backend.transactional() as tx:
            seen = (await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)).revision
        await _edit(lifecycle, backend, "hand", expected="h1")
        result = await _transition(lifecycle, backend, "verify", observed_revision=seen, reviewer="rev")
        assert result.item is None
        async with backend.transactional() as tx:
            item = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert item.state != "verified"

    _run(tmp_path, body)


def test_stale_observed_revision_is_a_lost_claim_even_for_a_noop_or_invalid_action(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1")
        async with backend.transactional() as tx:
            seen = (await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)).revision
        await _edit(lifecycle, backend, "hand", expected="h1")
        result = await _transition(
            lifecycle, backend, "publish", observed_revision=seen, role="editor", confidence=0.9, reviewer="rev"
        )
        assert result.item is None

    _run(tmp_path, body)


def test_unscored_content_change_resets_confidence_but_same_hash_keeps_it(tmp_path):
    async def body(lifecycle, backend):
        await _create(lifecycle, backend, "h1", confidence=0.95)
        async with backend.transactional() as tx:
            await lifecycle.write_content(tx, namespace=NS, slug=SLUG, content_hash="h1", expected_content_hash="h1")
        async with backend.transactional() as tx:
            kept = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert kept.confidence == pytest.approx(0.95)
        async with backend.transactional() as tx:
            await lifecycle.write_content(tx, namespace=NS, slug=SLUG, content_hash="h2", expected_content_hash="h1")
        async with backend.transactional() as tx:
            reset = await lifecycle.get(tx=tx, namespace=NS, slug=SLUG)
        assert reset.confidence == pytest.approx(0.5)

    _run(tmp_path, body)
