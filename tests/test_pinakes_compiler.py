"""PINAKES compiler (V8-P03) — fake-based unit tests.

These run on every host with no database: the repository and the memory
store are fakes and the model is the deterministic
:class:`~mnemos.domain.pinakes.compiler.FakeModelCompiler`, so the compile
step is exercised without a live engine or a network. The cross-engine SQL
shape is covered by ``tests/persistence/test_pinakes_compiler_contract.py``
(each live arm skips when its DSN variable is unset).

What is pinned here:

1. every claim in a compiled record carries a citation to the source memory
   ids and a content hash; a claim without a citation is rejected before any
   write is planned;
2. the citation is completed deterministically — the quote hash and the
   cited sources' content hashes are computed from the source snapshots, so
   two compiles of the same input produce the same citation bytes;
3. incremental compile: only sources whose content hash changed since the
   last compile make their records dirty; a record whose every cited source
   is unchanged is left untouched (not rebuilt, not re-stamped);
4. a deleted source marks its records dirty rather than compiling against a
   phantom;
5. concept dedup and merge: records for the same normalized concept key are
   merged deterministically with the citations unioned, and a merge that
   would drop a claim is refused;
6. the language-model call sits behind a small interface with a deterministic
   fake; no network is involved.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from mnemos.domain.pinakes.compiler import (
    COMPILER_VERSION,
    ClaimDraft,
    CompileError,
    CompiledClaim,
    FakeModelCompiler,
    MergeInput,
    RecordDraft,
    SourceSnapshot,
    StoredProvenance,
    UncitedClaim,
    complete_citation,
    compile_record,
    merge_concept_records,
    normalize_concept_key,
    normalize_content_hash,
    plan_incremental,
    quote_hash,
    record_content_hash,
    source_changes,
)
from mnemos.persistence.pinakes_compiler import PinakesCompiler

NS = "corpus"
SLUG = "sky-color"


# ── fakes ──────────────────────────────────────────────────────────────────


class _AsyncTx:
    """A transaction handle that can be used as an async context manager."""

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class _FakeMemoryRepo:
    """A memory repository fake: ``fetch_memory_by_id`` replays stored rows."""

    def __init__(self, rows: dict[str, dict[str, Any]] | None = None) -> None:
        self.rows = dict(rows or {})
        self.calls: list[str] = []

    async def fetch_memory_by_id(self, tx: Any, memory_id: str) -> dict[str, Any] | None:
        self.calls.append(memory_id)
        row = self.rows.get(memory_id)
        return {"archived_at": None, **row} if row is not None else None


class _FakeRecordRepo:
    """A compiled-record repository fake that records calls and replays rows."""

    def __init__(
        self,
        records: list[dict[str, Any]] | None = None,
        claims: dict[str, list[dict[str, Any]]] | None = None,
        sources: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self.records = list(records or [])
        self.claims = dict(claims or {})
        self.sources = dict(sources or {})
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.writes: list[dict[str, Any]] = []
        self.deletes: list[tuple[str, str]] = []

    async def list_records(
        self, tx: Any, *, namespace: str, state: Any = None, limit: Any = None
    ) -> list[dict[str, Any]]:
        self.calls.append(("list_records", {"namespace": namespace}))
        return list(self.records)

    async def list_record_sources(
        self, tx: Any, *, namespace: str, slug: str, limit: Any = None
    ) -> list[dict[str, Any]]:
        self.calls.append(("list_record_sources", {"namespace": namespace, "slug": slug}))
        return list(self.sources.get(slug, []))

    async def list_claims(self, tx: Any, *, namespace: str, slug: str, limit: Any = None) -> list[dict[str, Any]]:
        self.calls.append(("list_claims", {"namespace": namespace, "slug": slug}))
        return list(self.claims.get(slug, []))

    async def replace_record(self, tx: Any, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("replace_record", {"namespace": kwargs.get("namespace"), "slug": kwargs.get("slug")}))
        self.writes.append(kwargs)
        return {"namespace": kwargs.get("namespace"), "slug": kwargs.get("slug"), "revision": 1}

    async def delete_record(self, tx: Any, *, namespace: str, slug: str, audit: dict[str, Any] | None = None) -> int:
        self.calls.append(("delete_record", {"namespace": namespace, "slug": slug}))
        self.deletes.append((namespace, slug))
        self.records = [record for record in self.records if record["slug"] != slug]
        return 1


class _FakeBackend:
    """The ``transactional()`` source and repository exposure the compiler reads."""

    #: ``require_pinakes_records`` reads this set, so the fake advertises what
    #: it serves rather than being patched past the check.
    capabilities = frozenset({"pinakes_records"})

    def __init__(self, records: _FakeRecordRepo, memories: _FakeMemoryRepo) -> None:
        self.pinakes_records = records
        self.memories = memories

    def transactional(self, **kwargs: Any) -> _AsyncTx:
        return _AsyncTx()


def _compiler(
    records: _FakeRecordRepo,
    memories: _FakeMemoryRepo,
    model: FakeModelCompiler,
) -> PinakesCompiler:
    return PinakesCompiler.from_backend(_FakeBackend(records, memories), model)


def _snapshot(memory_id: str, content: str) -> SourceSnapshot:
    return SourceSnapshot(
        memory_id=memory_id,
        content=content,
        content_hash=normalize_content_hash(content),
    )


def _claim_draft(memory_id: str, text: str, quote: str) -> ClaimDraft:
    return ClaimDraft(text=text, source_memory_ids=(memory_id,), quote=quote, source_span="0-9")


# ── 1. every claim carries a citation; an uncited claim is rejected ────────


def test_a_claim_without_a_citation_is_rejected() -> None:
    draft = RecordDraft(
        subject="Sky color",
        claims=(_claim_draft("m1", "the sky is blue", ""),),  # no quote -> uncited
    )
    sources = {"m1": _snapshot("m1", "the sky is blue")}
    with pytest.raises(UncitedClaim):
        compile_record(draft.with_concept_key(), sources)


def test_a_claim_naming_no_source_is_rejected() -> None:
    draft = RecordDraft(subject="Sky color", claims=(ClaimDraft(text="the sky is blue", quote="q"),))
    with pytest.raises(UncitedClaim):
        compile_record(draft.with_concept_key(), {})


def test_a_citation_carrying_claim_compiles_with_hashes() -> None:
    draft = RecordDraft(
        subject="Sky color",
        claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),),
    )
    sources = {"m1": _snapshot("m1", "the sky is blue")}
    plan = compile_record(draft.with_concept_key(), sources)
    assert len(plan.claims) == 1
    claim = plan.claims[0]
    assert claim.citation.source_memory_ids == ("m1",)
    assert claim.citation.quote == "the sky is blue"
    # The quote hash and the source content hash are computed deterministically.
    assert claim.citation.quote_hash == quote_hash("the sky is blue")
    assert claim.citation.source_hashes == (normalize_content_hash("the sky is blue"),)
    # The record's content hash is deterministic over the whole payload.
    assert plan.content_hash == record_content_hash(
        subject=plan.subject,
        claims=plan.claims,
        entities=plan.entities,
        gist=plan.gist,
        body=plan.body,
        confidence=plan.confidence,
        valid_from=plan.valid_from,
        valid_until=plan.valid_until,
        permission=plan.permission,
    )


def test_complete_citation_rejects_a_source_the_run_did_not_read() -> None:
    draft = ClaimDraft(text="x", source_memory_ids=("m9",), quote="q")
    with pytest.raises(UncitedClaim):
        complete_citation(draft, {})


def test_a_claim_without_source_memory_ids_is_refused_as_a_compile_error() -> None:
    # The refusal is a CompileError at every level: the domain function and
    # the record compile both refuse the draft before any hash is computed.
    draft = ClaimDraft(text="unsupported statement", source_memory_ids=(), quote="q")
    with pytest.raises(CompileError):
        complete_citation(draft, {})
    record = RecordDraft(subject="Sky color", claims=(draft,))
    with pytest.raises(CompileError):
        compile_record(record.with_concept_key(), {})


def test_duplicate_source_ids_produce_one_canonical_citation() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue"), "m2": _snapshot("m2", "the sea is blue")}
    messy = ClaimDraft(text="both", source_memory_ids=("m1", "m2", "m1"), quote="q", source_span="0-1")
    clean = ClaimDraft(text="both", source_memory_ids=("m1", "m2"), quote="q", source_span="0-1")
    completed_messy = complete_citation(messy, sources)
    completed_clean = complete_citation(clean, sources)
    # The canonical form is identical whatever order or duplicates the input
    # carried: one hash per deduplicated id, in first-appearance order.
    assert completed_messy == completed_clean
    assert completed_messy.source_memory_ids == ("m1", "m2")
    assert completed_messy.source_hashes == (
        normalize_content_hash("the sky is blue"),
        normalize_content_hash("the sea is blue"),
    )
    assert len(completed_messy.source_hashes) == len(completed_messy.source_memory_ids)


def test_absent_citation_locations_have_one_compiled_form() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue")}
    plans = []
    for span in (None, ""):
        claim = ClaimDraft(text="sky", source_memory_ids=("m1",), quote="sky", source_span=span)
        plans.append(compile_record(RecordDraft(subject="Sky", claims=(claim,)), sources))
    assert plans[0].content_hash == plans[1].content_hash
    assert plans[0].claims[0].citation.to_row()["source_span"] == ""


def test_citations_are_completed_deterministically() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue")}
    draft = ClaimDraft(text="the sky is blue", source_memory_ids=("m1",), quote="the sky is blue", source_span="0-9")
    first = complete_citation(draft, sources)
    second = complete_citation(draft, sources)
    assert first == second
    assert first.quote_hash == quote_hash("the sky is blue")
    assert first.source_hashes == (normalize_content_hash("the sky is blue"),)


# ── 2. incremental compile ─────────────────────────────────────────────────


def test_an_unchanged_source_leaves_the_record_clean() -> None:
    stored = (StoredProvenance(source_memory_id="m1", content_hash=normalize_content_hash("the sky is blue")),)
    current = {"m1": _snapshot("m1", "the sky is blue")}
    decision = plan_incremental(stored, current)
    assert not decision.recompile
    assert decision.reason is None


def test_a_changed_source_makes_the_record_dirty() -> None:
    stored = (StoredProvenance(source_memory_id="m1", content_hash=normalize_content_hash("the sky is blue")),)
    current = {"m1": _snapshot("m1", "the sky is red")}
    decision = plan_incremental(stored, current)
    assert decision.recompile
    assert "changed" in (decision.reason or "")


def test_a_deleted_source_makes_the_record_dirty() -> None:
    stored = (StoredProvenance(source_memory_id="m1", content_hash=normalize_content_hash("the sky is blue")),)
    decision = plan_incremental(stored, {})
    assert decision.recompile
    assert "gone" in (decision.reason or "")


def test_source_changes_reports_each_source() -> None:
    stored = (
        StoredProvenance(source_memory_id="m1", content_hash=normalize_content_hash("a")),
        StoredProvenance(source_memory_id="m2", content_hash=normalize_content_hash("b")),
    )
    current = {"m1": _snapshot("m1", "a"), "m2": _snapshot("m2", "changed")}
    changes = source_changes(stored, current)
    assert len(changes) == 2
    assert not changes[0].changed
    assert changes[1].changed
    assert not changes[1].deleted


def test_newline_normalization_is_applied_before_hashing() -> None:
    assert normalize_content_hash("a\r\nb\rc") == normalize_content_hash("a\nb\nc")


def test_record_content_hash_normalizes_a_custom_permission_mapping() -> None:
    from collections.abc import Mapping as AbcMapping

    class _CustomMapping(AbcMapping):
        """A read-only mapping that is not a dict — the hash must still accept it."""

        def __init__(self, data: dict[str, Any]) -> None:
            self._data = data

        def __getitem__(self, key: str) -> Any:
            return self._data[key]

        def __iter__(self):
            return iter(self._data)

        def __len__(self) -> int:
            return len(self._data)

    claims: tuple[CompiledClaim, ...] = ()
    as_dict = record_content_hash(
        subject="s",
        claims=claims,
        entities=(),
        gist="g",
        body="b",
        confidence=0.5,
        valid_from=None,
        valid_until=None,
        permission={"scope": "private"},
    )
    as_mapping = record_content_hash(
        subject="s",
        claims=claims,
        entities=(),
        gist="g",
        body="b",
        confidence=0.5,
        valid_from=None,
        valid_until=None,
        permission=_CustomMapping({"scope": "private"}),
    )
    assert as_dict == as_mapping
    with pytest.raises(CompileError):
        record_content_hash(
            subject="s",
            claims=claims,
            entities=(),
            gist="g",
            body="b",
            confidence=0.5,
            valid_from=None,
            valid_until=None,
            permission="not-a-mapping",  # type: ignore[arg-type]
        )


# ── 3. concept dedup and merge ─────────────────────────────────────────────


def test_concept_keys_fold_case_accents_and_spacing() -> None:
    assert normalize_concept_key("  Café  Blue ") == normalize_concept_key("cafe blue")
    assert normalize_concept_key("Onboarding") != normalize_concept_key("onboarding guide")


def test_merge_unions_citations_and_never_drops_a_claim() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue"), "m2": _snapshot("m2", "the sea is blue")}
    first = compile_record(
        RecordDraft(
            subject="Sky color",
            claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),),
        ).with_concept_key(),
        sources,
    )
    second = compile_record(
        RecordDraft(
            subject="sky color",
            claims=(_claim_draft("m2", "the sea is blue", "the sea is blue"),),
        ).with_concept_key(),
        sources,
    )
    assert first.concept_key == second.concept_key
    merged = merge_concept_records(
        [
            MergeInput(slug="a", revision=1, plan=first),
            MergeInput(slug="b", revision=1, plan=second),
        ]
    )
    assert merged.slug == "a"
    # Both claims survive: the citations are unioned, never dropped.
    assert len(merged.claims) == 2
    assert {claim.citation.source_memory_ids[0] for claim in merged.claims} == {"m1", "m2"}
    assert merged.merged_from == ("a", "b")
    # The merged content hash is recomputed over the merged payload.
    assert merged.content_hash == record_content_hash(
        subject=merged.subject,
        claims=merged.claims,
        entities=merged.entities,
        gist=merged.gist,
        body=merged.body,
        confidence=merged.confidence,
        valid_from=merged.valid_from,
        valid_until=merged.valid_until,
        permission=merged.permission,
    )


def test_merge_is_deterministic_across_input_orders() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue"), "m2": _snapshot("m2", "the sea is blue")}
    first = compile_record(
        RecordDraft(
            subject="Sky color", claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),)
        ).with_concept_key(),
        sources,
    )
    second = compile_record(
        RecordDraft(
            subject="sky color", claims=(_claim_draft("m2", "the sea is blue", "the sea is blue"),)
        ).with_concept_key(),
        sources,
    )
    inputs = [MergeInput(slug="a", revision=1, plan=first), MergeInput(slug="b", revision=1, plan=second)]
    forward = merge_concept_records(inputs)
    backward = merge_concept_records(list(reversed(inputs)))
    assert forward.content_hash == backward.content_hash
    # The claim order is a function of the record set, not of the input
    # order: both directions produce the same texts AND the same ordinals.
    assert [claim.text for claim in forward.claims] == [claim.text for claim in backward.claims]
    assert [claim.order for claim in forward.claims] == [claim.order for claim in backward.claims]
    assert [claim.order for claim in forward.claims] == [0, 1]
    assert forward.slug == "a"  # the surviving slug is the first input's, stable across runs


def test_merge_reindexes_ordinals_and_keeps_every_claim_field() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue"), "m2": _snapshot("m2", "the sea is blue")}
    first = compile_record(
        RecordDraft(
            subject="Sky color",
            claims=(
                _claim_draft("m1", "the sky is blue", "the sky is blue"),
                _claim_draft("m1", "blue at noon", "blue at noon"),
            ),
        ).with_concept_key(),
        sources,
    )
    second = compile_record(
        RecordDraft(
            subject="sky color", claims=(_claim_draft("m2", "the sea is blue", "the sea is blue"),)
        ).with_concept_key(),
        sources,
    )
    merged = merge_concept_records(
        [MergeInput(slug="a", revision=1, plan=first), MergeInput(slug="b", revision=1, plan=second)]
    )
    # Three distinct claims survive, re-indexed 0..2 with no gaps.
    assert len(merged.claims) == 3
    assert [claim.order for claim in merged.claims] == [0, 1, 2]
    # Every claim keeps its text and its full citation through the re-index.
    for claim in merged.claims:
        assert claim.text
        assert claim.citation.source_memory_ids
        assert claim.citation.quote
        assert claim.citation.quote_hash
    # The merge is idempotent: feeding the merged claims back as drafts and
    # merging with the original inputs again produces the same claim set
    # (no claim duplicated, none dropped).
    replay_claims = tuple(
        ClaimDraft(
            text=claim.text,
            source_memory_ids=claim.citation.source_memory_ids,
            quote=claim.citation.quote,
            source_span=claim.citation.source_span,
        )
        for claim in merged.claims
    )
    replay = compile_record(RecordDraft(subject="Sky color", claims=replay_claims).with_concept_key(), sources)
    again = merge_concept_records(
        [
            MergeInput(slug="a", revision=2, plan=first),
            MergeInput(slug="b", revision=1, plan=second),
            MergeInput(slug="c", revision=1, plan=replay),
        ]
    )
    assert {_citation_signature_safe(claim) for claim in again.claims} == {
        _citation_signature_safe(claim) for claim in merged.claims
    }
    assert len(again.claims) == len(merged.claims)


def _citation_signature_safe(claim: CompiledClaim) -> tuple[Any, ...]:
    return (claim.citation.source_memory_ids, claim.citation.quote, claim.citation.quote_hash, claim.text)


def test_merge_refuses_a_mixed_concept_batch() -> None:
    sources = {"m1": _snapshot("m1", "the sky is blue")}
    sky = compile_record(
        RecordDraft(subject="Sky color", claims=(_claim_draft("m1", "x", "y"),)).with_concept_key(), sources
    )
    sea = compile_record(
        RecordDraft(subject="Sea color", claims=(_claim_draft("m1", "x", "y"),)).with_concept_key(), sources
    )
    with pytest.raises(CompileError):
        merge_concept_records([MergeInput(slug="a", revision=1, plan=sky), MergeInput(slug="b", revision=1, plan=sea)])


def test_merge_of_an_empty_batch_is_refused() -> None:
    with pytest.raises(CompileError):
        merge_concept_records([])


# ── 4. the model interface and its deterministic fake ──────────────────────


def test_fake_model_compiler_is_deterministic_and_source_bound() -> None:
    draft = RecordDraft(
        subject="Sky color", claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),)
    ).with_concept_key()
    fake = FakeModelCompiler(drafts=(draft,))
    sources = [_snapshot("m1", "the sky is blue")]
    first = asyncio.run(fake.compile(sources))
    second = asyncio.run(fake.compile(sources))
    assert first == second
    assert len(first) == 1
    # A draft citing a source the run did not read is dropped, not returned.
    assert asyncio.run(fake.compile([])) == ()


def test_compiler_version_is_stamped() -> None:
    assert COMPILER_VERSION == "pinakes-compiler-1"


# ── 5. the service binds the domain to the repository ──────────────────────


def test_compile_namespace_skips_unchanged_records_and_recompiles_changed_ones() -> None:
    # One record citing m1; the source's current hash matches the stored one.
    unchanged_hash = normalize_content_hash("the sky is blue")
    records = _FakeRecordRepo(
        records=[{"namespace": NS, "slug": SLUG, "subject": "Sky color", "revision": 3}],
        sources={SLUG: [{"source_memory_id": "m1", "source_version": 1, "content_hash": unchanged_hash}]},
    )
    memories = _FakeMemoryRepo({"m1": {"content": "the sky is blue", "content_hash": unchanged_hash}})
    draft = RecordDraft(
        subject="Sky color", claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),)
    ).with_concept_key()
    model = FakeModelCompiler(drafts=(draft,))
    compiler = _compiler(records, memories, model)
    plans = asyncio.run(compiler.compile_namespace(namespace=NS))
    # The record is unchanged: nothing was written.
    assert plans == []
    assert records.writes == []


def test_compile_namespace_recompiles_a_changed_source() -> None:
    stored_hash = normalize_content_hash("the sky is blue")
    records = _FakeRecordRepo(
        records=[{"namespace": NS, "slug": SLUG, "subject": "Sky color", "revision": 3}],
        sources={SLUG: [{"source_memory_id": "m1", "source_version": 1, "content_hash": stored_hash}]},
    )
    memories = _FakeMemoryRepo(
        {"m1": {"content": "the sky is red", "content_hash": normalize_content_hash("the sky is red")}}
    )
    draft = RecordDraft(
        subject="Sky color", claims=(_claim_draft("m1", "the sky is red", "the sky is red"),)
    ).with_concept_key()
    model = FakeModelCompiler(drafts=(draft,))
    compiler = _compiler(records, memories, model)
    plans = asyncio.run(compiler.compile_namespace(namespace=NS))
    assert len(plans) == 1
    # The write carried the revision the run read as its fence.
    assert records.writes[0]["expected_revision"] == 3
    # Every claim written carries its citation.
    written_claims = records.writes[0]["claims"]
    assert written_claims[0]["source_memory_ids"] == ["m1"]
    assert written_claims[0]["quote_hash"] == quote_hash("the sky is red")


def test_merge_concept_writes_the_merged_plan_to_the_first_slug() -> None:
    # Two stored records for the same concept, each with one claim.
    claim_row = lambda memory_id, text: {  # noqa: E731
        "claim_index": 0,
        "claim_text": text,
        "source_memory_ids": [memory_id],
        "quote": text,
        "source_span": "0-9",
        "quote_hash": quote_hash(text),
        "source_hashes": [normalize_content_hash(text)],
    }
    records = _FakeRecordRepo(
        records=[
            {"namespace": NS, "slug": "a", "subject": "Sky color", "revision": 1, "entities": [], "confidence": 0.5},
            {"namespace": NS, "slug": "b", "subject": "sky color", "revision": 2, "entities": [], "confidence": 0.6},
        ],
        claims={
            "a": [claim_row("m1", "the sky is blue")],
            "b": [claim_row("m2", "the sea is blue")],
        },
        sources={
            "a": [
                {
                    "source_memory_id": "m1",
                    "source_version": 1,
                    "content_hash": normalize_content_hash("the sky is blue"),
                }
            ],
            "b": [
                {
                    "source_memory_id": "m2",
                    "source_version": 1,
                    "content_hash": normalize_content_hash("the sea is blue"),
                }
            ],
        },
    )
    memories = _FakeMemoryRepo(
        {
            "m1": {"content": "the sky is blue", "content_hash": normalize_content_hash("the sky is blue")},
            "m2": {"content": "the sea is blue", "content_hash": normalize_content_hash("the sea is blue")},
        }
    )
    compiler = _compiler(records, memories, FakeModelCompiler())
    merged = asyncio.run(compiler.merge_concept(namespace=NS, concept_key=normalize_concept_key("Sky color")))
    assert merged is not None
    assert merged.slug == "a"
    assert len(merged.claims) == 2
    # The merged plan was written to the surviving slug with its revision fence.
    assert records.writes[0]["slug"] == "a"
    assert records.writes[0]["expected_revision"] == 1
    # The folded record is deleted: the deduplication leaves the concept
    # with exactly one record.
    assert records.deletes == [(NS, "b")]
    # The highest confidence of the inputs survives the merge.
    assert merged.confidence == 0.6


def test_merge_concept_refuses_when_the_record_set_changed_during_the_merge() -> None:
    # The race fence: a record added to the concept between the merge's
    # first read and its write check refuses the merge instead of
    # silently ignoring the new record. The fake simulates the race by
    # appending a record on the second list_records read.
    claim_row = {
        "claim_index": 0,
        "claim_text": "the sky is blue",
        "source_memory_ids": ["m1"],
        "quote": "the sky is blue",
        "source_span": "0-9",
        "quote_hash": quote_hash("the sky is blue"),
        "source_hashes": [normalize_content_hash("the sky is blue")],
    }
    records = _FakeRecordRepo(
        records=[
            {"namespace": NS, "slug": "a", "subject": "Sky color", "revision": 1, "entities": [], "confidence": 0.5},
        ],
        claims={"a": [claim_row]},
        sources={
            "a": [
                {
                    "source_memory_id": "m1",
                    "source_version": 1,
                    "content_hash": normalize_content_hash("the sky is blue"),
                }
            ]
        },
    )
    original_list_records = records.list_records

    list_count = 0

    async def racing_list_records(
        tx: Any, *, namespace: str, state: Any = None, limit: Any = None
    ) -> list[dict[str, Any]]:
        nonlocal list_count
        list_count += 1
        rows = await original_list_records(tx, namespace=namespace, state=state, limit=limit)
        if list_count == 2:
            # A concurrent writer landed a second record for the concept.
            rows = rows + [
                {
                    "namespace": NS,
                    "slug": "b",
                    "subject": "Sky color",
                    "revision": 1,
                    "entities": [],
                    "confidence": 0.5,
                },
            ]
        return rows

    records.list_records = racing_list_records  # type: ignore[method-assign]
    memories = _FakeMemoryRepo(
        {"m1": {"content": "the sky is blue", "content_hash": normalize_content_hash("the sky is blue")}}
    )
    compiler = _compiler(records, memories, FakeModelCompiler())
    with pytest.raises(CompileError):
        asyncio.run(compiler.merge_concept(namespace=NS, concept_key=normalize_concept_key("Sky color")))
    # The refusal happened before any write: nothing was stored or deleted.
    assert records.writes == []
    assert records.deletes == []


def test_compile_namespace_deletes_a_record_whose_sources_all_gone() -> None:
    # One record citing m1; the source was deleted, so the read returns no
    # row and the record cannot be recompiled against phantoms.
    stored_hash = normalize_content_hash("the sky is blue")
    records = _FakeRecordRepo(
        records=[{"namespace": NS, "slug": SLUG, "subject": "Sky color", "revision": 3}],
        sources={SLUG: [{"source_memory_id": "m1", "source_version": 1, "content_hash": stored_hash}]},
    )
    memories = _FakeMemoryRepo({})  # the source row is gone
    draft = RecordDraft(
        subject="Sky color", claims=(_claim_draft("m1", "the sky is blue", "the sky is blue"),)
    ).with_concept_key()
    compiler = _compiler(records, memories, FakeModelCompiler(drafts=(draft,)))
    plans = asyncio.run(compiler.compile_namespace(namespace=NS))
    # The record was deleted, not recompiled and not left empty.
    assert plans == []
    assert records.writes == []
    assert records.deletes == [(NS, SLUG)]


def test_merge_concept_returns_none_for_an_unknown_key() -> None:
    records = _FakeRecordRepo(records=[{"namespace": NS, "slug": "a", "subject": "Ocean", "revision": 1}])
    memories = _FakeMemoryRepo({})
    compiler = _compiler(records, memories, FakeModelCompiler())
    assert asyncio.run(compiler.merge_concept(namespace=NS, concept_key=normalize_concept_key("Sky color"))) is None
