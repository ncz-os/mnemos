"""PINAKES compiler merge restrictions - unit tests for permission restrictiveness and source count bounds.

This module tests two product defects in the PINAKES compiler:

1. **Permission restrictiveness**: When merging records with different permission modes,
   the merged record must take the MOST RESTRICTIVE permission (never widen access).

2. **Source count bounds**: A merge must require at least two distinct source records
   (a one-record merge is a no-op that should be rejected).
"""

from __future__ import annotations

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


def test_permission_order_private_vs_group_readable() -> None:
    """A private source (700) merged with a group-readable source (644) must produce 700."""
    draft_private = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 700},
    ).with_concept_key()

    draft_group = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 644},
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_private = compile_record(draft_private, {"m1": snapshot_m1})
    plan_group = compile_record(draft_group, {"m2": snapshot_m2})

    input_private = MergeInput(slug="a", revision=1, plan=plan_private, provenance=())
    input_group = MergeInput(slug="b", revision=1, plan=plan_group, provenance=())

    merged = merge_concept_records([input_private, input_group])

    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 700


def test_permission_order_group_vs_world_readable() -> None:
    """A group-readable source (640) merged with a world-readable source (644) must produce 640."""
    draft_group = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 640},
    ).with_concept_key()

    draft_world = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 644},
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_group = compile_record(draft_group, {"m1": snapshot_m1})
    plan_world = compile_record(draft_world, {"m2": snapshot_m2})

    input_group = MergeInput(slug="a", revision=1, plan=plan_group, provenance=())
    input_world = MergeInput(slug="b", revision=1, plan=plan_world, provenance=())

    merged = merge_concept_records([input_group, input_world])

    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 640


def test_permission_order_equal_modes() -> None:
    """When all sources have the same permission, the merge keeps that permission."""
    draft_a = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 600},
    ).with_concept_key()

    draft_b = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 600},
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_a = compile_record(draft_a, {"m1": snapshot_m1})
    plan_b = compile_record(draft_b, {"m2": snapshot_m2})

    input_a = MergeInput(slug="a", revision=1, plan=plan_a, provenance=())
    input_b = MergeInput(slug="b", revision=1, plan=plan_b, provenance=())

    merged = merge_concept_records([input_a, input_b])

    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 600


def test_merge_requires_at_least_two_sources() -> None:
    """A merge with exactly one source must be rejected."""
    draft = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )

    plan = compile_record(draft, {"m1": snapshot_m1})
    input_one = MergeInput(slug="a", revision=1, plan=plan, provenance=())

    with pytest.raises(MergeConflict, match="at least 2"):
        merge_concept_records([input_one])


def test_merge_rejects_duplicate_source_records() -> None:
    """A merge with duplicate source records (same slug) must be rejected."""
    draft_a = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
    ).with_concept_key()

    draft_b = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_a = compile_record(draft_a, {"m1": snapshot_m1})
    plan_b = compile_record(draft_b, {"m2": snapshot_m2})

    # Two inputs with the same slug (duplicate source record)
    input_dup_1 = MergeInput(slug="a", revision=1, plan=plan_a, provenance=())
    input_dup_2 = MergeInput(slug="a", revision=2, plan=plan_b, provenance=())

    with pytest.raises(MergeConflict, match="duplicate source records"):
        merge_concept_records([input_dup_1, input_dup_2])


def test_merge_allows_distinct_source_records() -> None:
    """A merge with distinct source records (different slugs) must succeed."""
    draft_a = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
    ).with_concept_key()

    draft_b = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_a = compile_record(draft_a, {"m1": snapshot_m1})
    plan_b = compile_record(draft_b, {"m2": snapshot_m2})

    # Two inputs with different slugs (distinct source records)
    input_a = MergeInput(slug="a", revision=1, plan=plan_a, provenance=())
    input_b = MergeInput(slug="b", revision=1, plan=plan_b, provenance=())

    merged = merge_concept_records([input_a, input_b])

    assert merged is not None
    assert merged.slug == "a"  # lowest slug survives
    assert len(merged.claims) == 2  # both claims unioned


def test_permission_order_consolidated_pointer_refuses_merge() -> None:
    """A consolidated pointer (400) is not a readable source, so the merge is refused.

    ``permission_mode = 400`` is the read-only pointer MORPHEUS stamps on an
    original that has been folded into a canonical record (it is written
    together with ``consolidated_into`` by every engine's
    ``apply_consolidation_tombstone``). Such a row is a pointer, not readable
    content, so folding it into a compiled record would carry a mode that no
    longer describes readable content — the merge is refused rather than
    ordering a pointer by restrictiveness.
    """
    draft_readonly = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 400},
    ).with_concept_key()

    draft_owner = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 700},
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_readonly = compile_record(draft_readonly, {"m1": snapshot_m1})
    plan_owner = compile_record(draft_owner, {"m2": snapshot_m2})

    input_readonly = MergeInput(slug="a", revision=1, plan=plan_readonly, provenance=())
    input_owner = MergeInput(slug="b", revision=1, plan=plan_owner, provenance=())

    with pytest.raises(MergeConflict, match="consolidated pointer"):
        merge_concept_records([input_readonly, input_owner])


def test_permission_order_unknown_mode_refuses_merge() -> None:
    """A source with an unknown permission mode must refuse the merge."""
    draft_known = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 600},
    ).with_concept_key()

    draft_unknown = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 999},  # Unknown mode
    ).with_concept_key()

    snapshot_m1 = SourceSnapshot(
        memory_id="m1",
        content="content 1",
        content_hash=normalize_content_hash("content 1"),
    )
    snapshot_m2 = SourceSnapshot(
        memory_id="m2",
        content="content 2",
        content_hash=normalize_content_hash("content 2"),
    )

    plan_known = compile_record(draft_known, {"m1": snapshot_m1})
    plan_unknown = compile_record(draft_unknown, {"m2": snapshot_m2})

    input_known = MergeInput(slug="a", revision=1, plan=plan_known, provenance=())
    input_unknown = MergeInput(slug="b", revision=1, plan=plan_unknown, provenance=())

    with pytest.raises(MergeConflict, match="unknown permission mode"):
        merge_concept_records([input_known, input_unknown])


def test_merge_exceeds_maximum_sources() -> None:
    """A merge with more than MAX_MERGE_SOURCES must be rejected."""
    from mnemos.domain.pinakes.compiler import MAX_MERGE_SOURCES

    # Create MAX_MERGE_SOURCES + 1 inputs
    inputs = []
    for i in range(MAX_MERGE_SOURCES + 1):
        draft = RecordDraft(
            subject="Test concept",
            claims=(
                ClaimDraft(text=f"claim {i}", source_memory_ids=(f"m{i}",), quote=f"quote {i}", source_span="0-9"),
            ),
        ).with_concept_key()

        snapshot = SourceSnapshot(
            memory_id=f"m{i}",
            content=f"content {i}",
            content_hash=normalize_content_hash(f"content {i}"),
        )

        plan = compile_record(draft, {f"m{i}": snapshot})
        inputs.append(MergeInput(slug=f"slug{i}", revision=1, plan=plan, provenance=()))

    with pytest.raises(MergeConflict, match="exceeds the maximum"):
        merge_concept_records(inputs)


def test_merge_all_sources_same_permission() -> None:
    """When all sources have the same permission, the merge keeps that permission."""
    draft_a = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 1", source_memory_ids=("m1",), quote="quote 1", source_span="0-9"),),
        permission={"permission_mode": 644},
    ).with_concept_key()

    draft_b = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 2", source_memory_ids=("m2",), quote="quote 2", source_span="0-9"),),
        permission={"permission_mode": 644},
    ).with_concept_key()

    draft_c = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text="claim 3", source_memory_ids=("m3",), quote="quote 3", source_span="0-9"),),
        permission={"permission_mode": 644},
    ).with_concept_key()

    snapshots = {
        f"m{i}": SourceSnapshot(
            memory_id=f"m{i}",
            content=f"content {i}",
            content_hash=normalize_content_hash(f"content {i}"),
        )
        for i in range(1, 4)
    }

    plan_a = compile_record(draft_a, {"m1": snapshots["m1"]})
    plan_b = compile_record(draft_b, {"m2": snapshots["m2"]})
    plan_c = compile_record(draft_c, {"m3": snapshots["m3"]})

    input_a = MergeInput(slug="a", revision=1, plan=plan_a, provenance=())
    input_b = MergeInput(slug="b", revision=1, plan=plan_b, provenance=())
    input_c = MergeInput(slug="c", revision=1, plan=plan_c, provenance=())

    merged = merge_concept_records([input_a, input_b, input_c])

    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 644
