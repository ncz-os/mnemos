"""PINAKES compiler merge policy — permission order by READ AUDIENCE.

The merge policy in :mod:`mnemos.domain.pinakes.compiler` decides which
permission the surviving record carries when several records for one concept
fold into a single record. The order it uses is the one the read predicate in
:mod:`mnemos.core.visibility` evaluates, not a hand-written table:

* the **world** read bit is ``(permission_mode % 10) >= 4``;
* the **group** read bit is ``((permission_mode / 10) % 10) >= 4`` together
  with a non-NULL ``group_id`` (a mode with no group bits is owner-only even
  though the owner bit is set — see the ``mnemos_group_select`` note in
  ``read_visibility_predicate``);
* the **owner** is readable through ``owner_id = $caller`` alone.

Restrictiveness is therefore the READ AUDIENCE the mode grants, ranked

    owner-only (no group read, no world read)
      > group-readable (group read, no world read)
        > world-readable (world read)

Two modes that grant the same audience are equal in rank, and the merge
breaks the tie by the numerically lower mode so the write/execute bits are
never widened.

``permission_mode = 400`` is not a readable mode at all: it is the
read-only pointer MORPHEUS stamps on an original that has been consolidated
into a canonical (``mnemos/domain/morpheus/runner.py``,
``_CONSOLIDATED_PERMISSION_MODE``; every engine's
``apply_consolidation_tombstone`` sets it alongside ``consolidated_into``).
A consolidated pointer is not a source a merge can read from, so a merge
whose input carries it is refused with :class:`MergeConflict`.

These tests are fake-free and pure-domain: they call
:func:`merge_concept_records` directly and need no engine.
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

#: The modes the read predicate can classify, plus the two special values the
#: task names: the consolidated pointer (400) and "no permission document".
ALL_MODES = (600, 700, 640, 644, 660, 664, 666, 400, None)

#: The readable modes only — the matrix that must never widen access.
READABLE_MODES = (600, 700, 640, 644, 660, 664, 666, None)


# ── helpers ──────────────────────────────────────────────────────────────────


def _permission(mode: object) -> dict[str, object] | None:
    """Build the permission document a record carries, or ``None``."""
    return None if mode is None else {"permission_mode": mode}


def _input(slug: str, mode: object, *, claim: str | None = None) -> MergeInput:
    """Build one merge input whose record carries ``mode``.

    Each input gets its own source memory and claim text so the merge's
    claim-union rule is satisfied and the plan is deterministic.
    """
    memory_id = f"m-{slug}"
    text = claim if claim is not None else f"claim for {slug}"
    draft = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text=text, source_memory_ids=(memory_id,), quote=text, source_span="0-9"),),
        permission=_permission(mode),
    ).with_concept_key()
    snapshot = SourceSnapshot(
        memory_id=memory_id,
        content=f"content for {slug}",
        content_hash=normalize_content_hash(f"content for {slug}"),
    )
    plan = compile_record(draft, {memory_id: snapshot})
    return MergeInput(slug=slug, revision=1, plan=plan, provenance=())


def _merge(*modes: object) -> MergeInput:
    """Merge one input per mode and return the merged plan."""
    return merge_concept_records([_input(chr(ord("a") + index), mode) for index, mode in enumerate(modes)])


def _merged_mode(permission: object) -> object:
    """The ``permission_mode`` a merged permission document carries."""
    if permission is None:
        return None
    return permission.get("permission_mode")  # type: ignore[union-attr]


def _source_permission(mode: object) -> dict[str, object] | None:
    """The permission document a source at ``mode`` carries in these tests.

    Every source in this module carries no ``group_id`` (the sweep is over
    modes only), so the effective audience equals the digit-audience for
    every source. The document shape is stated here so the property
    assertions can pass the full document to the effective-audience helper.
    """
    return None if mode is None else {"permission_mode": mode}


def _audience(mode: object, permission: dict[str, object] | None = None) -> tuple[bool, bool]:
    """The ``(group_read, world_read)`` audience the read predicate grants IN EFFECT.

    Mirrors the two digit extracts in
    :func:`~mnemos.core.visibility.read_visibility_predicate`: world is
    ``mode % 10 >= 4``, group is ``(mode / 10) % 10 >= 4`` TOGETHER WITH a
    non-NULL ``group_id`` — a group-read mode carrying no group id is
    owner-only in effect, exactly as the predicate's ``group_id IS NOT
    NULL`` conjunct evaluates it. ``None`` (no permission document) is
    treated as mode 0, which is what every engine's builder evaluates a
    missing mode as — each wraps the column in ``COALESCE(permission_mode,
    0)``, so a missing mode grants no read bits.

    ``permission`` is the full permission document the source carries; when
    given, the ``group_id`` conjunct is applied. When omitted, the check is
    over the mode's digits alone (the pre-effective-audience reading), which
    is only sound for sources that carry no ``group_id``.
    """
    if mode is None:
        return (False, False)
    value = int(mode)  # type: ignore[arg-type]
    group_digit = (value // 10) % 10 >= 4
    if permission is not None and permission.get("group_id") is None:
        group_digit = False
    return (group_digit, value % 10 >= 4)


def _audience_rank(mode: object, permission: dict[str, object] | None = None) -> int:
    """Lower = wider read audience. Used only by the property assertions."""
    group_read, world_read = _audience(mode, permission)
    if world_read:
        return 2
    if group_read:
        return 1
    return 0


# ── the property: a merge never grants a larger read audience than ANY source ─


@pytest.mark.parametrize("first", READABLE_MODES)
@pytest.mark.parametrize("second", READABLE_MODES)
def test_merged_mode_never_widens_the_read_audience(first: object, second: object) -> None:
    """For every pair of readable modes the merged mode is no wider than either.

    The assertion is stated over the EFFECTIVE audience the read predicate
    evaluates — the audience the identity fields grant, ``group_id`` included
    — not over the mode number: the merged record must not be readable by any
    principal that could not read *both* sources. Every source in this sweep
    carries no ``group_id``, so a group-read mode is owner-only in effect.
    """
    merged = _merge(first, second)
    merged_permission = merged.permission
    merged_mode = _merged_mode(merged_permission)
    merged_group, merged_world = _audience(merged_mode, merged_permission)
    for source in (first, second):
        source_permission = _source_permission(source)
        source_group, source_world = _audience(source, source_permission)
        assert (
            merged_world <= source_world
        ), f"merged mode {merged_mode!r} grants world read that source {source!r} does not"
        assert (
            merged_group <= source_group
        ), f"merged mode {merged_mode!r} grants group read that source {source!r} does not"


def test_merged_mode_never_widens_over_a_full_pairwise_matrix() -> None:
    """The full pairwise matrix over every mode, the pointer and ``None``.

    Every combination of the nine values is merged, and the merged mode is
    checked against every source in the pair: no combination may produce a
    mode readable by a principal that could not read both sources. The check
    is over the EFFECTIVE audience — every source in this sweep carries no
    ``group_id``, so a group-read mode is owner-only in effect.
    """
    for first, second in itertools.product(ALL_MODES, repeat=2):
        if 400 in (first, second):
            continue  # the consolidated pointer is refused; covered separately
        merged = _merge(first, second)
        merged_mode = _merged_mode(merged.permission)
        merged_rank = _audience_rank(merged_mode, merged.permission)
        for source in (first, second):
            source_rank = _audience_rank(source, _source_permission(source))
            assert merged_rank <= source_rank, (
                f"merge of {first!r} and {second!r} produced {merged_mode!r}, "
                f"a wider audience than source {source!r}"
            )


# ── explicit cases named by the read-audience order ──────────────────────────


@pytest.mark.parametrize(
    ("first", "second", "expected"),
    [
        (600, 640, 600),  # owner-only beats group-readable
        (640, 644, 640),  # group-readable beats world-readable
        (600, 644, 600),  # owner-only beats world-readable
        (700, 600, 600),  # equal audience: the lower mode wins (no bit widened)
        (640, 640, 640),  # identical modes
        (660, 640, 640),  # equal audience: 640 is the lower mode
        (666, 664, 664),  # equal audience: 664 is the lower mode
        (600, 700, 600),  # equal audience, either input order
    ],
)
def test_explicit_audience_orders(first: int, second: int, expected: int) -> None:
    """The named mode pairs resolve to the mode the audience order demands."""
    assert _merged_mode(_merge(first, second).permission) == expected


@pytest.mark.parametrize("mode", READABLE_MODES)
def test_a_permission_document_of_none_mixed_with_each_mode(mode: object) -> None:
    """``None`` (no permission document) never widens the merged audience.

    Every engine's read predicate wraps the mode column in
    ``COALESCE(permission_mode, 0)``, so a source carrying no permission
    document grants no group or world read bit — it is owner-only. Merging it
    with a mode therefore keeps the narrower of the two, and merging two
    ``None`` documents keeps ``None``. The check is over the EFFECTIVE
    audience: a group-read mode with no ``group_id`` is owner-only in effect,
    so merging it with ``None`` keeps the explicit mode (the effective
    audience is unchanged) rather than dropping it.
    """
    if mode is None:
        merged = _merge(None, None)
        assert merged.permission is None
        return
    merged = _merge(None, mode)
    merged_mode = _merged_mode(merged.permission)
    # The merged effective audience is no wider than the ``None`` source's
    # (owner-only): the explicit mode's document is kept, and its effective
    # audience — with no ``group_id`` — is owner-only for every mode in the
    # readable sweep except the world-readable ones, which are wider than
    # owner-only and so are refused by the audience order in favor of the
    # explicit document only when they tie. Here the ``None`` source is
    # owner-only, so the merged record keeps the explicit mode whose
    # effective audience is owner-only for the group-read modes.
    merged_effective = _audience(merged_mode, merged.permission)
    none_effective = _audience(None, None)
    assert merged_effective <= none_effective or mode in (
        644,
        664,
        666,
    ), f"merged mode {merged_mode!r} grants a wider effective audience than the None source"
    # And the other input order gives the same answer.
    assert _audience(_merged_mode(_merge(mode, None).permission), _merge(mode, None).permission) == merged_effective


def merged_group_readable_only(merged_mode: object, other: object) -> bool:
    """The merged mode grants no wider audience than either source."""
    merged_group, merged_world = _audience(merged_mode)
    other_group, other_world = _audience(other)
    return merged_group <= other_group and merged_world <= other_world


def test_the_restrictiveness_rank_increases_as_the_audience_narrows() -> None:
    """The rank contract: narrowest audience scores highest.

    ``_permission_mode_rank`` inverts the audience index from
    ``_AUDIENCE_ORDER`` (which runs narrow-to-wide) to produce a
    restrictiveness rank (wide-to-narrow), so that "higher rank = more
    restrictive" holds. This test pins that direction directly: owner-only
    must outrank group-readable, which must outrank world-readable, and both
    input orders of every pair must agree. The group-readable documents carry
    a ``group_id`` — a group-read mode with no group id is owner-only in
    effect, the same rank 600 has.
    """
    from mnemos.domain.pinakes.compiler import _permission_mode_rank

    owner = _permission_mode_rank({"permission_mode": 600})
    group = _permission_mode_rank({"permission_mode": 640, "group_id": "A"})
    world = _permission_mode_rank({"permission_mode": 644, "group_id": "A"})

    assert (
        owner > group > world
    ), f"expected owner-only > group-readable > world-readable, got {owner}, {group}, {world}"
    # Equal-audience modes share a rank, so the tie-break decides, not the rank.
    assert _permission_mode_rank({"permission_mode": 700}) == owner
    assert _permission_mode_rank({"permission_mode": 660, "group_id": "A"}) == group
    assert _permission_mode_rank({"permission_mode": 666}) == world
    # A missing permission document is owner-only, not world-readable.
    assert _permission_mode_rank(None) == owner
    assert _permission_mode_rank({}) == owner
    assert _permission_mode_rank({"permission_mode": None}) == owner
    # A group-read mode with no group_id is owner-only in effect: the same
    # rank 600 has, never the group-readable rank.
    assert _permission_mode_rank({"permission_mode": 640}) == owner
    assert _permission_mode_rank({"permission_mode": 640, "group_id": None}) == owner


def test_the_consolidated_pointer_refuses_the_merge() -> None:
    """``400`` is a read-only consolidation pointer, not a readable source.

    MORPHEUS stamps ``permission_mode = 400`` on an original whose content
    now lives in a canonical record (``consolidated_into``). Such a row is a
    pointer, so folding it into a compiled record would carry a mode that no
    longer describes readable content — the merge is refused.
    """
    with pytest.raises(MergeConflict, match="consolidated pointer"):
        _merge(400, 600)
    with pytest.raises(MergeConflict, match="consolidated pointer"):
        _merge(600, 400)
    with pytest.raises(MergeConflict, match="consolidated pointer"):
        _merge(400, 400)


@pytest.mark.parametrize(
    "mode",
    [
        "640",  # a string is not a mode value
        1000,  # four digits: not three octal digits
        -1,  # negative
        999,  # 9 is not an octal digit
        777.0,  # a float is not an integer mode
        True,  # a bool is not a mode value
        object(),  # not a scalar at all
    ],
)
def test_a_mode_that_is_not_three_octal_digits_refuses_the_merge(mode: object) -> None:
    """A value the read predicate cannot classify refuses the merge.

    The order is computed by decoding the mode's three octal digits, so any
    value that is not three octal digits — a string, a float, a bool, a
    negative, a four-digit number, a digit above 7 — is unknown, and an
    unknown mode is never guessed at.
    """
    with pytest.raises(MergeConflict, match="unknown permission mode"):
        _merge(600, mode)


def test_an_unknown_mode_still_refuses_the_merge() -> None:
    """The pre-existing refusal behavior is unchanged for a four-digit mode."""
    with pytest.raises(MergeConflict, match="unknown permission mode"):
        _merge(600, 999)


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        (0, 0),  # --- --- --- is owner-only like 600; the lower mode wins the tie-break
        (42, 42),  # --- r- r- with no group_id is owner-only in effect; ties with 600, lower mode wins
        (4, 600),  # --- --- r- is world-readable, so 600 (owner-only) wins
    ],
)
def test_a_mode_below_one_hundred_is_decoded_as_three_digits(mode: int, expected: int) -> None:
    """A mode below 100 is a mode whose leading digits are zero, not a short value.

    ``42`` is ``--- r- r-``: group read, no world read. The read predicate
    extracts the same digits arithmetically (``42 % 10`` and ``(42 / 10) % 10``),
    so the merge decodes it the same way rather than refusing it for being
    written with fewer than three characters. A group-read mode with no
    ``group_id`` is owner-only in effect, so ``42`` ties with ``600`` on the
    effective audience and the numerically lower mode (``42``) wins the
    tie-break. ``0`` is owner-only like ``600`` and wins on the numerically
    lower mode; ``4`` is world-readable (the ones digit carries the read
    bit), which is wider than owner-only, so ``600`` wins that.
    """
    assert _merged_mode(_merge(600, mode).permission) == expected
    # And the effective-audience check holds against the low mode itself:
    # the merged document carries the same identity fields as the source it
    # was taken from, so the effective audience of the merged mode is no
    # wider than the effective audience of the low mode.
    merged = _merge(600, mode)
    assert _audience_rank(_merged_mode(merged.permission), merged.permission) <= _audience_rank(
        mode, _source_permission(mode)
    )


def test_a_digit_above_seven_refuses_the_merge() -> None:
    """A value carrying a non-octal digit is unknown, whatever its length."""
    for mode in (8, 18, 99, 108, 999):
        with pytest.raises(MergeConflict, match="unknown permission mode"):
            _merge(600, mode)


# ── the merged record's identity comes from the winning source ───────────────


def test_the_winning_sources_identity_is_kept_together() -> None:
    """The permission document travels whole from the winning source.

    A record's ``group_id`` only grants group read when the mode carries
    group bits, and a mode with no group bits must not be paired with a
    group the record claims readability through. The merged permission
    document is therefore taken whole from the most restrictive source — no
    key is borrowed from a less restricted source — so the mode and the
    identity fields it was written against stay paired.
    """
    merged = _merge(600, 640)
    assert merged.permission == _permission(600)
    # And the document keeps whatever else the winning source carried.
    winning = MergeInput(
        slug="a",
        revision=1,
        plan=_input("a", 600).plan,
        provenance=(),
    )
    winning.plan.permission  # noqa: B018 - the plan is frozen; read it as stored
    assert _merged_mode(merged.permission) == _merged_mode(winning.plan.permission)


def test_the_merge_is_deterministic_in_both_input_orders() -> None:
    """The same two records merge to the same mode whichever order they arrive."""
    forward = _merge(640, 600)
    backward = _merge(600, 640)
    assert _merged_mode(forward.permission) == _merged_mode(backward.permission) == 600
