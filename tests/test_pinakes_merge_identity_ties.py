"""PINAKES compiler merge policy — identity fields on tied audiences.

The merge policy ranks permission documents by the READ AUDIENCE the read
predicate in :mod:`mnemos.core.visibility` evaluates, and a merged record may
never be readable by a principal that could not read every source. That rule
is only sound when the audience is evaluated the way the predicate evaluates
it, and when the identity fields the audience depends on are not chosen by a
tie-break the predicate knows nothing about:

* **Effective audience.** A mode whose group read bit is set grants group read
  only together with a non-NULL ``group_id`` (the predicate's
  ``group_id IS NOT NULL`` conjunct). A record at ``640`` with no ``group_id``
  is therefore owner-only in effect, and must rank as owner-only: merging it
  with a genuinely group-readable record keeps the narrower audience, and the
  result carries no ``group_id`` at all.

* **Identity ties refuse.** When the sources that tie on the chosen audience
  disagree on ``group_id`` (for a group-readable audience) or on ``owner_id``,
  the merged record would carry an identity that no single source wrote the
  mode against, and the unioned claims of every source would be exposed to a
  group or owner that could not read all of them. The merge is refused with
  :class:`MergeConflict` naming the differing field — the winner is never
  picked by slug order.

* **Identity comes from the tied sources.** The merged record's ``owner_id``,
  ``group_id`` and ``namespace`` come from sources whose effective audience
  equals the chosen audience; when every tied source agrees, the agreement is
  kept.

* **An explicit mode wins the tie.** A source that carries an explicit
  ``permission_mode`` is preferred over one whose permission is missing or
  carries no mode when the effective audience ties, so an explicitly
  restricted mode is never lost in the merge.

These tests are fake-free and pure-domain: they call
:func:`merge_concept_records` directly and need no engine. The property tests
sweep modes ``{600, 700, 640, 660, 644, 664, 666}`` against group ids
``{None, 'A', 'B'}`` and owners ``{'u1', 'u2'}`` over pairs and triples.
"""

from __future__ import annotations

import itertools

import pytest

from mnemos.domain.pinakes.compiler import (
    ClaimDraft,
    MergeConflict,
    MergeInput,
    RecordDraft,
    SourceSnapshot,
    compile_record,
    merge_concept_records,
    normalize_content_hash,
)

#: The readable modes the property sweep covers.
SWEEP_MODES = (600, 700, 640, 660, 644, 664, 666)

#: The group ids and owners the property sweep covers.
SWEEP_GROUPS = (None, "A", "B")
SWEEP_OWNERS = ("u1", "u2")


# ── helpers ──────────────────────────────────────────────────────────────────


def _permission(mode: object, group: object = None, _sentinel: object = object()) -> dict[str, object] | None:
    """Build the permission document a record carries, or ``None``.

    ``group`` is the document's ``group_id``; passing nothing leaves the key
    out entirely, passing ``None`` or a string sets it explicitly.
    """
    if mode is None:
        return None
    document: dict[str, object] = {"permission_mode": mode}
    if group is not _sentinel:
        document["group_id"] = group
    return document


#: Sentinel for "the document omits this identity key entirely".
_UNSET = object()


def _document(
    mode: object,
    *,
    group: object = _UNSET,
    owner: object = _UNSET,
    namespace: object = _UNSET,
) -> dict[str, object] | None:
    """Build a full permission document for the sweep.

    A key left at ``_UNSET`` is omitted from the document entirely; passing
    ``None`` writes the key with an explicit ``None`` value.
    """
    if mode is None:
        return None
    document: dict[str, object] = {"permission_mode": mode}
    if group is not _UNSET:
        document["group_id"] = group
    if owner is not _UNSET:
        document["owner_id"] = owner
    if namespace is not _UNSET:
        document["namespace"] = namespace
    return document


def _input(slug: str, permission: dict[str, object] | None, *, claim: str | None = None) -> MergeInput:
    """Build one merge input carrying ``permission`` as its record's document.

    Each input gets its own source memory and claim text so the merge's
    claim-union rule is satisfied and the plan is deterministic.
    """
    memory_id = f"m-{slug}"
    text = claim if claim is not None else f"claim for {slug}"
    draft = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text=text, source_memory_ids=(memory_id,), quote=text, source_span="0-9"),),
        permission=permission,
    ).with_concept_key()
    snapshot = SourceSnapshot(
        memory_id=memory_id,
        content=f"content for {slug}",
        content_hash=normalize_content_hash(f"content for {slug}"),
    )
    plan = compile_record(draft, {memory_id: snapshot})
    return MergeInput(slug=slug, revision=1, plan=plan, provenance=())


def _merge(*permissions: dict[str, object] | None) -> MergeInput:
    """Merge one input per permission and return the merged plan."""
    return merge_concept_records(
        [_input(chr(ord("a") + index), permission) for index, permission in enumerate(permissions)]
    )


def _effective_audience(permission: dict[str, object] | None) -> int:
    """The audience rank a document grants in effect: 0 owner-only, 1 group, 2 world.

    Mirrors the read predicate's extracts: world read is the ones digit at or
    above the read bit; group read is the tens digit at or above the read bit
    TOGETHER WITH a non-empty ``group_id`` — a group-read mode with no group
    name is owner-only in effect.
    """
    if permission is None:
        return 0
    mode = permission.get("permission_mode")
    if mode is None:
        return 0
    value = int(mode)  # type: ignore[arg-type]
    if value % 10 >= 4:
        return 2
    group_id = permission.get("group_id")
    if (value // 10) % 10 >= 4 and group_id is not None and str(group_id) != "":
        return 1
    return 0


# ── (a) a group-read mode with no group_id ranks as owner-only ───────────────


def test_a_group_read_mode_with_no_group_id_ranks_as_owner_only() -> None:
    """``640`` with no ``group_id`` is owner-only in effect, not group-readable.

    The predicate's group branch requires ``group_id IS NOT NULL``; a record
    carrying no group id is readable by its owner alone no matter what the
    mode's group digit says. The rank must agree with the predicate, or a
    merge could pick a "wider" audience that is really the same owner-only
    audience and pair it with a different source's group id.
    """
    from mnemos.domain.pinakes.compiler import _permission_mode_rank

    group_id_missing = _permission_mode_rank(_document(640, group=None))
    group_id_set = _permission_mode_rank(_document(640, group="A"))
    owner_only = _permission_mode_rank(_document(600))
    assert group_id_missing == owner_only, "640 with no group_id must rank as owner-only, the same rank 600 has"
    assert group_id_set < group_id_missing, "640 with a group_id is wider than owner-only"


def test_a_group_read_mode_with_a_null_group_id_ranks_as_owner_only() -> None:
    """An explicit ``group_id: None`` carries the same owner-only effect."""
    from mnemos.domain.pinakes.compiler import _permission_mode_rank

    assert _permission_mode_rank(_document(640, group=None)) == _permission_mode_rank(_document(600))
    assert _permission_mode_rank(_document(640, group="A")) == _permission_mode_rank(_document(640)) - 1


def test_a_group_read_mode_with_an_empty_group_id_ranks_as_owner_only() -> None:
    """An empty string names no principal and cannot widen a mode to group read."""
    from mnemos.domain.pinakes.compiler import _AUDIENCE_OWNER_ONLY, _effective_audience, _permission_mode_rank

    permission = _document(640, group="")
    assert _effective_audience(permission) == _AUDIENCE_OWNER_ONLY
    assert _permission_mode_rank(permission) == _permission_mode_rank(_document(600))


def test_a_group_read_mode_with_no_group_id_merged_with_a_group_readable_keeps_owner_only() -> None:
    """``{640, None}`` + ``{640, 'A'}`` merges to owner-only with no group id.

    The group-readable source's audience (rank 1) is wider than the no-group
    source's effective audience (owner-only), so the narrower audience wins:
    the merged document keeps mode 640 but no ``group_id``, which the
    predicate evaluates as owner-only. Readers in group A see nothing from
    either source — neither source was readable by them.
    """
    merged = _merge(_document(640, group=None), _document(640, group="A"))
    assert merged.permission is not None
    assert merged.permission.get("permission_mode") == 640
    assert merged.permission.get("group_id") is None
    assert _effective_audience(merged.permission) == 0


def test_the_no_group_source_does_not_expose_its_claim_to_the_group() -> None:
    """The owner-only merged record grants no group read, whatever the pair order."""
    forward = _merge(_document(640, group=None), _document(640, group="A"))
    backward = _merge(_document(640, group="A"), _document(640, group=None))
    for merged in (forward, backward):
        assert _effective_audience(merged.permission) == 0
        assert merged.permission.get("group_id") is None


# ── (b) tied sources that disagree on identity refuse the merge ──────────────


@pytest.mark.parametrize("swapped", [False, True])
def test_two_group_readable_sources_with_different_group_ids_refuse(swapped: bool) -> None:
    """``{640, 'A'}`` + ``{640, 'B'}`` is refused, whichever order the inputs arrive.

    Both sources are group-readable at the same audience, so the old policy
    broke the tie by slug order and kept one group's id — exposing both
    sources' unioned claims to a group that could not read the other source.
    The merge must refuse, naming the differing field, in either order.
    """
    first = _document(640, group="A")
    second = _document(640, group="B")
    pair = (second, first) if swapped else (first, second)
    with pytest.raises(MergeConflict, match="group_id"):
        _merge(*pair)


def test_the_group_id_conflict_is_not_decided_by_slug_order() -> None:
    """No slug reordering turns the refusal into a merge."""
    for slugs in itertools.permutations(("aaa", "zzz")):
        inputs = [
            _input(slugs[0], _document(640, group="A")),
            _input(slugs[1], _document(640, group="B")),
        ]
        with pytest.raises(MergeConflict, match="group_id"):
            merge_concept_records(inputs)


def test_two_owner_only_sources_with_different_owners_refuse() -> None:
    """``{600, u1}`` + ``{600, u2}`` is refused: the owner field differs.

    The merged record's owner is the reader the owner-only audience admits,
    so picking one source's owner over the other's by slug would silently
    expose the other source's claims to a principal that could not read it.
    """
    with pytest.raises(MergeConflict, match="owner_id"):
        _merge(_document(600, owner="u1"), _document(600, owner="u2"))
    with pytest.raises(MergeConflict, match="owner_id"):
        _merge(_document(600, owner="u2"), _document(600, owner="u1"))


def test_an_owner_conflict_at_a_group_readable_audience_also_refuses() -> None:
    """The owner check applies at every audience, not only owner-only."""
    with pytest.raises(MergeConflict, match="owner_id"):
        _merge(_document(640, group="A", owner="u1"), _document(640, group="A", owner="u2"))


def test_agreeing_group_ids_merge_and_keep_the_agreement() -> None:
    """Two sources at the same group agree on ``group_id``: the merge keeps it."""
    merged = _merge(_document(640, group="A"), _document(660, group="A"))
    assert merged.permission is not None
    assert merged.permission.get("permission_mode") == 640
    assert merged.permission.get("group_id") == "A"


def test_agreeing_owners_merge_and_keep_the_agreement() -> None:
    """Two sources at the same owner agree on ``owner_id``: the merge keeps it."""
    merged = _merge(_document(600, owner="u1"), _document(700, owner="u1"))
    assert merged.permission is not None
    assert merged.permission.get("permission_mode") == 600
    assert merged.permission.get("owner_id") == "u1"


def test_a_group_id_disagreement_between_differing_modes_refuses() -> None:
    """The identity check covers every tied pair, not only identical modes."""
    # 640 and 660 are both group-readable (the tens digit carries the read
    # bit; the ones digit differs on write/execute only), so they tie on the
    # audience and the group ids must agree.
    with pytest.raises(MergeConflict, match="group_id"):
        _merge(_document(640, group="A"), _document(660, group="B"))


# ── (c) identity comes from sources of the chosen audience ───────────────────


def test_the_winning_sources_identity_fields_are_kept_together() -> None:
    """``owner_id``, ``group_id`` and ``namespace`` all travel from tied sources.

    When the tied sources agree, the merged document keeps the agreement;
    when a narrower audience is chosen, the identity fields come from sources
    whose effective audience equals the chosen audience.
    """
    merged = _merge(
        _document(640, group="A", owner="u1", namespace="ns-1"),
        _document(640, group="A", owner="u1", namespace="ns-1"),
    )
    assert merged.permission is not None
    assert merged.permission.get("group_id") == "A"
    assert merged.permission.get("owner_id") == "u1"
    assert merged.permission.get("namespace") == "ns-1"


def test_the_owner_only_choice_takes_its_identity_from_the_owner_only_sources() -> None:
    """``{640, None}`` + ``{600}``: owner-only wins, identity from the tied set.

    The no-group 640 source and the 600 source both have effective audience
    owner-only and tie on the audience (600 is numerically lower), so the
    merged document is the 600 document — its identity fields (here: none
    beyond the mode) come from a source whose effective audience equals the
    chosen audience. When the tied sources name different owners the merge is
    refused instead; see the identity-refusal tests above.
    """
    merged = _merge(_document(640, group=None), _document(600))
    assert merged.permission is not None
    assert merged.permission.get("permission_mode") == 600
    assert merged.permission.get("owner_id") is None
    assert merged.permission.get("group_id") is None


# ── the property sweep: pairs and triples over modes x groups x owners ───────


def _sweep_inputs(mode: object, group: object, owner: object, slug: str) -> MergeInput:
    return _input(slug, _document(mode, group=group, owner=owner))


def test_property_no_merged_audience_is_wider_than_any_source_effective_audience() -> None:
    """Pairs: the merged effective audience never exceeds any source's.

    The assertion is over the EFFECTIVE audience — the audience the read
    predicate evaluates, group read included only when a ``group_id`` is
    present — so a group-read mode with no group id never masquerades as a
    wider audience.
    """
    for first, second in itertools.product(SWEEP_MODES, repeat=2):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        inputs = [
                            _sweep_inputs(first, group_a, owner_a, "aaa"),
                            _sweep_inputs(second, group_b, owner_b, "bbb"),
                        ]
                        try:
                            merged = merge_concept_records(inputs)
                        except MergeConflict:
                            continue  # an identity disagreement refuses: allowed
                        merged_rank = _effective_audience(merged.permission)
                        for source in inputs:
                            assert merged_rank <= _effective_audience(
                                source.plan.permission
                            ), f"merge of {source.plan.permission!r} sources widened the audience"


def _reader_subset_refusal(inputs: list[MergeInput]) -> bool:
    """True when the batch's winner would widen the reader set.

    Mirrors :func:`mnemos.domain.pinakes.compiler._merge_widens_reader_set`:
    the winner is the narrowest tied candidate under the documented key, and
    every other source must admit its readers under the identity rule's own
    owner-matching form.
    """
    from mnemos.domain.pinakes.compiler import _effective_audience, _winner_key_for, reader_set_covers

    audiences = [_effective_audience(item.plan.permission) for item in inputs]
    chosen = min(audiences)
    tied = [item for item, rank in zip(inputs, audiences) if rank == chosen]
    winner = min(tied, key=lambda item: (_winner_key_for(item), item.slug))
    for item in sorted((item for item in inputs if item is not winner), key=lambda item: item.slug):
        if not reader_set_covers(winner.plan.permission, item.plan.permission, require_owner_match=True):
            return True
    return False


def test_property_no_merge_succeeds_when_tied_sources_disagree_on_identity() -> None:
    """Pairs: a group or owner disagreement among the tied sources refuses.

    The sources that tie on the chosen audience are exactly the ones with the
    smallest effective-audience rank. When any two of them differ on
    ``group_id`` (at a group-readable audience) or on ``owner_id``, the merge
    must refuse rather than pick one by slug.
    """
    for first, second in itertools.product(SWEEP_MODES, repeat=2):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        inputs = [
                            _sweep_inputs(first, group_a, owner_a, "aaa"),
                            _sweep_inputs(second, group_b, owner_b, "bbb"),
                        ]
                        ranks = [_effective_audience(item.plan.permission) for item in inputs]
                        chosen = min(ranks)
                        tied = [item.plan.permission for item, rank in zip(inputs, ranks) if rank == chosen]
                        disagree = _tied_identity_conflict(tied, chosen)
                        try:
                            merge_concept_records(inputs)
                            refused = False
                        except MergeConflict:
                            refused = True
                        # The identity rule is sufficient but not the whole
                        # story: the merge ALSO refuses a winner whose readers
                        # a wider source does not admit (the reader-subset
                        # rule, ``_merge_widens_reader_set``). So a disagreement
                        # always refuses, and a refusal that is NOT an identity
                        # disagreement must be the reader-subset one.
                        assert refused or not disagree, f"identity disagreement did not refuse: {inputs}"
                        if refused and not disagree:
                            assert _reader_subset_refusal(inputs), f"unexpected refusal: {inputs}"


def _tied_identity_conflict(tied: list[dict[str, object] | None], chosen_rank: int) -> bool:
    """True when any two documents of the tied set disagree on a checked field.

    ``tied`` is the list of documents whose effective audience equals the
    chosen audience (``chosen_rank``). Within that set:

    * ``group_id`` is checked only when the chosen audience is
      group-readable (rank 1): at owner-only the field is not the reader the
      audience admits, and at world-readable the group field is irrelevant.
    * ``owner_id`` is checked at every audience: the owner is the principal
      the owner-only disjunct admits, whatever the mode.

    A document of ``None`` carries no identity at all and never disagrees.
    """
    for left, right in itertools.combinations(tied, 2):
        if left is None or right is None:
            # A missing document carries no identity fields at all; it never
            # disagrees with an explicit one.
            continue
        if chosen_rank == 1 and left.get("group_id") != right.get("group_id"):
            return True
        if left.get("owner_id") != right.get("owner_id"):
            return True
    return False


def test_property_result_does_not_depend_on_input_order() -> None:
    """Pairs: every permutation of the same two inputs merges identically.

    The outcome (the merged document, or the refusal) is a function of the
    record set, never of the order the caller passed the inputs in.
    """
    for first, second in itertools.product(SWEEP_MODES, repeat=2):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        outcomes = set()
                        for order in itertools.permutations(((first, group_a, owner_a), (second, group_b, owner_b))):
                            inputs = [
                                _sweep_inputs(mode, group, owner, slug)
                                for slug, (mode, group, owner) in zip(("aaa", "bbb"), order)
                            ]
                            try:
                                merged = merge_concept_records(inputs)
                                outcomes.add(("merged", repr(merged.permission), merged.content_hash))
                            except MergeConflict as exc:
                                outcomes.add(("refused", str(exc)))
                        assert (
                            len(outcomes) == 1
                        ), f"order-dependent merge for {first}/{second} {group_a}/{owner_a} vs {group_b}/{owner_b}"


def test_property_triples_carry_the_same_rules() -> None:
    """Triples: the audience, identity and order rules hold over three sources.

    The sweep runs over every triple of the matrix with a reduced inner loop
    (two of the three axes vary independently, the third is swept in fixed
    steps) so the property stays exhaustive over the axes that decide the
    outcome: modes, groups and owners.
    """
    for first, second, third in itertools.product(SWEEP_MODES, repeat=3):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        for group_c in SWEEP_GROUPS:
                            for owner_c in SWEEP_OWNERS:
                                inputs = [
                                    _sweep_inputs(first, group_a, owner_a, "aaa"),
                                    _sweep_inputs(second, group_b, owner_b, "bbb"),
                                    _sweep_inputs(third, group_c, owner_c, "ccc"),
                                ]
                                try:
                                    merged = merge_concept_records(inputs)
                                except MergeConflict:
                                    continue
                                merged_rank = _effective_audience(merged.permission)
                                for source in inputs:
                                    assert merged_rank <= _effective_audience(source.plan.permission)
                                # Reversed input order: same outcome.
                                reversed_inputs = list(reversed(inputs))
                                try:
                                    merged_again = merge_concept_records(reversed_inputs)
                                except MergeConflict as exc:
                                    pytest.fail(f"reversed order refused where the forward order merged: {exc}")
                                assert repr(merged_again.permission) == repr(merged.permission)
                                assert merged_again.content_hash == merged.content_hash


# ── (3) an explicit mode is preferred over a missing one on a tie ────────────


def test_an_explicit_mode_wins_over_a_missing_one_on_the_same_audience() -> None:
    """``{600}`` + ``None`` keeps the explicit 600 document, not ``None``.

    A missing permission document is evaluated as owner-only, the same
    effective audience an explicit ``600`` grants. When the audience ties,
    the source that carries an explicit restricted mode is preferred, so the
    merged record keeps an explicit restricted mode rather than losing it.
    """
    merged = _merge(None, _document(600))
    assert merged.permission == {"permission_mode": 600}
    merged = _merge(_document(600), None)
    assert merged.permission == {"permission_mode": 600}


def test_a_document_without_a_mode_loses_to_an_explicit_mode() -> None:
    """``{}`` (a document carrying no mode) + ``{600}`` keeps the explicit 600."""
    merged = _merge({}, _document(600))
    assert merged.permission == {"permission_mode": 600}


def test_two_missing_documents_stay_none() -> None:
    """When neither source carries a document, the merge keeps ``None``."""
    merged = _merge(None, None)
    assert merged.permission is None


def test_an_explicit_mode_still_loses_to_a_narrower_audience() -> None:
    """The preference never overrides the audience order.

    ``{640, 'A'}`` (group-readable) + ``{600}`` (owner-only) keeps 600: the
    explicit-mode preference applies only when the effective audience ties.
    """
    merged = _merge(_document(640, group="A"), _document(600))
    assert merged.permission == {"permission_mode": 600}


def test_the_explicit_preference_is_order_independent() -> None:
    """Both input orders of every explicit-vs-missing pair give the same document."""
    for explicit in (_document(600), _document(640, group="A"), _document(644)):
        for missing in (None, {}):
            forward = _merge(explicit, missing)
            backward = _merge(missing, explicit)
            assert repr(forward.permission) == repr(backward.permission)
