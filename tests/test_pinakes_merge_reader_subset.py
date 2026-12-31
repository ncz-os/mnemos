"""The reader-subset rule of the PINAKES concept merge.

A concept merge folds the claims of every source into one record, so the
merged record may never be readable by a principal that could not read each
source. The rule is checked over the readers the read predicate in
:mod:`mnemos.core.visibility` actually evaluates — the owner disjunct, the
group disjunct, the world disjunct and the per-row ACL escape hatch — and
never over a set of strings that has to invent a name for "everyone":

* **Typed principals, no sentinel.** An owner id and a group id are rendered
  in the predicate's own namespace (``user:<id>``, ``group:<id>``), so a
  principal named ``world`` is the principal it is and never the world-read
  flag. A world-readable document is compared as the flag it is.
* **A malformed mode refuses.** A consolidated pointer (``400``), a
  non-integer, a bool or a value that is not three octal digits raises
  :class:`MergeConflict` through the reader-set classification instead of
  yielding an empty set: an empty set is a subset of every source's, so it
  would classify a malformed document as safe against everything.
* **A missing mode keeps its owner.** Every engine evaluates a NULL mode as
  ``COALESCE(permission_mode, 0)``, i.e. owner-only; the owner the document
  names is still a reader, because the owner disjunct carries no mode
  conjunct.
* **The merge enforces it.** :func:`merge_concept_records` runs the check over
  every source and keeps the narrowest tied candidate that covers them all, so
  the outcome stays a function of the record set and never of the order the
  inputs arrived in.

The service-level tests run the same rule through
:class:`~mnemos.persistence.pinakes_compiler.PinakesCompiler`, once against
fakes and once against the SQLite engine — the one engine available without a
live database.
"""

from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.domain.pinakes.compiler import (
    ClaimDraft,
    MergeConflict,
    MergeInput,
    RecordDraft,
    SourceSnapshot,
    _read_disjuncts,
    acl_read_principals,
    compile_record,
    merge_concept_records,
    normalize_concept_key,
    normalize_content_hash,
    reader_set,
    reader_set_covers,
)
from mnemos.persistence.pinakes_compiler import PinakesCompiler
from mnemos.persistence.sqlite import SqliteBackend

NS = "corpus"

#: The modes the property sweep covers: the owner-only, group-readable and
#: world-readable audiences the predicate distinguishes.
SWEEP_MODES = (600, 700, 640, 660, 644, 664, 666)
SWEEP_GROUPS = (None, "A", "B")
SWEEP_OWNERS = ("u1", "u2")


# ── helpers ────────────────────────────────────────────────────────────────


def _doc(mode: object, *, group: object = None, owner: object = None) -> dict | None:
    """A permission document; ``None`` when ``mode`` is ``None``."""
    if mode is None:
        return None
    return {"permission_mode": mode, "group_id": group, "owner_id": owner}


def _input(slug: str, permission: dict | None, *, claim: str | None = None) -> MergeInput:
    """One merge input whose record carries ``permission``."""
    memory_id = f"m-{slug}"
    text = claim or f"claim for {slug}"
    content = f"content for {slug}"
    draft = RecordDraft(
        subject="Test concept",
        claims=(ClaimDraft(text=text, source_memory_ids=(memory_id,), quote=text, source_span="0-9"),),
        permission=permission,
    ).with_concept_key()
    snapshot = SourceSnapshot(
        memory_id=memory_id,
        content=content,
        content_hash=normalize_content_hash(content),
    )
    plan = compile_record(draft, {memory_id: snapshot})
    return MergeInput(slug=slug, revision=1, plan=plan, provenance=())


def _merge(*permissions: dict | None) -> Any:
    """Merge one input per permission and return the merged plan."""
    return merge_concept_records(
        [_input(chr(ord("a") + index), permission) for index, permission in enumerate(permissions)]
    )


# ── (a) typed principals: the "world" sentinel is gone ──────────────────────


def test_an_owner_named_world_is_not_the_world_read_flag() -> None:
    """``owner_id = 'world'`` is a principal, never the world-read disjunct.

    The old representation put the literal ``"world"`` in the same set as the
    owner and group ids, so a private source whose owner happened to be named
    ``world`` produced the same reader set as a world-readable one, and the
    subset check passed on a public result folded from a private source. The
    principal is namespaced, so it is the principal it is.
    """
    private = _doc(600, owner="world")
    public = _doc(604, owner="world")
    assert reader_set(private) == {"user:world"}
    assert reader_set(public) == {"user:world"}
    assert _read_disjuncts(private)[2] is False
    assert _read_disjuncts(public)[2] is True
    # A world-readable result is not covered by a source that is not world
    # readable, even when the two name the same owner.
    assert reader_set_covers(public, private) is False
    assert reader_set_covers(public, _doc(644, owner="world")) is True


def test_a_genuine_world_readable_source_is_not_denied_to_everyone() -> None:
    """World read admits every principal, so anyone can read such a source.

    The symbolic set could not express that: a world-readable source yielded
    ``{'alice', 'world'}``, which does not contain an unrelated owner, so a
    valid narrowing merge was refused. The flag form does not have that
    problem — and a source whose owner disjunct names no one never substitutes
    for the result's owner, which is what the narrowing relies on.
    """
    public_source = _doc(644, owner=None, group="A")
    narrowed = _doc(600, owner="bob")
    assert reader_set_covers(narrowed, public_source) is True
    assert reader_set_covers(narrowed, public_source, require_owner_match=True) is True
    # ... and the merge itself accepts the narrowing.
    merged = _merge(public_source, narrowed)
    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 600


def test_an_owner_and_a_group_with_the_same_text_stay_distinct() -> None:
    """``owner_id = 'team'`` and ``group_id = 'team'`` are two principals."""
    owner, groups, world = _read_disjuncts(_doc(640, group="team", owner="team"))
    assert owner == {"user:team"}
    assert groups == {"group:team"}
    assert world is False


# ── (b) a malformed mode refuses instead of returning an empty set ──────────


@pytest.mark.parametrize("mode", [400, 999, 1000, -1, "600", True, 6.0])
def test_an_unclassifiable_mode_refuses_the_reader_check(mode: object) -> None:
    """An explicit mode this module cannot classify raises, never yields [].

    An empty set is a subset of every source's reader set, so returning one
    would classify a malformed document as safe against everything.
    """
    document = _doc(mode, owner="alice")
    with pytest.raises(MergeConflict):
        reader_set(document)
    with pytest.raises(MergeConflict):
        reader_set_covers(document, _doc(600, owner="alice"))
    with pytest.raises(MergeConflict):
        reader_set_covers(_doc(600, owner="alice"), document)


def test_the_consolidated_pointer_mode_is_refused_like_every_other_unrankable_mode() -> None:
    """``400`` is a read-only pointer: it is never a reader of anything."""
    pointer = _doc(400, owner="alice")
    with pytest.raises(MergeConflict, match="consolidated pointer"):
        reader_set(pointer)
    with pytest.raises(MergeConflict, match="consolidated pointer"):
        _merge(pointer, _doc(600, owner="alice"))


# ── (c) a missing mode keeps the owner it names ─────────────────────────────


def test_a_document_with_no_mode_keeps_its_owner() -> None:
    """The owner disjunct carries no mode conjunct: the owner reads it."""
    document = {"owner_id": "alice"}
    assert reader_set(document) == {"user:alice"}
    assert _read_disjuncts(document) == (frozenset({"user:alice"}), frozenset(), False)
    # A mode-less document is not world readable, so it covers no one else.
    assert reader_set_covers(_doc(600, owner="bob"), document) is False
    assert reader_set_covers(_doc(600, owner="alice"), document) is True


def test_a_missing_document_names_no_reader() -> None:
    """``None`` grants nothing: no owner, no group, no world read."""
    assert reader_set(None) == frozenset()
    assert _read_disjuncts(None) == (frozenset(), frozenset(), False)
    # An empty reader set is covered by every source, and a named reader is
    # covered only by a source that names it.
    assert reader_set_covers(None, _doc(600, owner="alice")) is True
    assert reader_set_covers(_doc(600, owner="alice"), None) is False


# ── (d) the audience and the ACL escape hatch ───────────────────────────────


def test_a_group_read_mode_without_a_group_id_admits_no_group() -> None:
    """The predicate's ``group_id IS NOT NULL`` conjunct is honoured."""
    assert _read_disjuncts(_doc(640, group=None, owner="alice")) == (frozenset({"user:alice"}), frozenset(), False)
    assert reader_set_covers(_doc(640, group="A", owner="alice"), _doc(640, group=None, owner="alice")) is False


def test_acl_grants_are_read_from_the_row_and_widen_only() -> None:
    """The ACL disjunct is a per-row table, read from the grants it carries.

    A grant naming a principal covers that principal for a source whose
    document does not name them; a grant with no read bit admits no one.
    """
    grants = [{"principal": "user:bob", "perm": 4}, {"principal": "group:A", "perm": 2}]
    assert acl_read_principals(grants) == {"user:bob"}
    assert acl_read_principals({"user:bob": 4, "group:A": 2}) == {"user:bob"}
    document = _doc(600, owner="alice")
    assert reader_set(document, grants) == {"user:alice", "user:bob"}
    # The result's ACL-named reader is covered by a source carrying the grant.
    result = _doc(600, owner="alice")
    assert reader_set_covers(result, document, source_grants=grants) is True
    assert reader_set_covers(result, document, result_grants=grants, source_grants=grants) is True
    # Without the grant the same check refuses: the escape hatch is the only
    # thing that admitted bob.
    assert reader_set_covers(result, document, result_grants=grants) is False


def test_an_unreadable_acl_grant_shape_is_not_comparable() -> None:
    """A grant list of an unknown shape reports 'not comparable', never []."""
    assert reader_set_covers(_doc(600, owner="alice"), _doc(600, owner="alice"), source_grants=6) is None
    with pytest.raises(MergeConflict):
        acl_read_principals(6)


# ── (e) the merge enforces the rule ─────────────────────────────────────────


def test_the_merge_refuses_a_widening_only_when_no_candidate_covers() -> None:
    """A widening that no tied candidate avoids refuses the merge.

    The identity rule refuses a disagreement inside the tied set; this is the
    case the reader-subset check adds: a wider source whose owner disjunct
    names no one and whose group disjunct does not carry the result's owner, so
    the merged document would admit a reader no source admits. The narrower
    candidate is kept when it covers, and the merge refuses when none does.
    """
    # The tied set is {600/None, 600/u1}: the identity rule refuses the pair
    # because the two tied sources disagree on owner_id, and no candidate can
    # cover a source whose owner no tied source names.
    with pytest.raises(MergeConflict):
        _merge(_doc(600, owner=None), _doc(600, owner="u1"), _doc(644, owner=None))
    # The same pair with a covering candidate merges instead of refusing.
    merged = _merge(_doc(600, owner="u1"), _doc(644, owner="u1"))
    assert merged.permission is not None
    assert merged.permission["owner_id"] == "u1"


def test_the_merge_keeps_the_narrowest_candidate_that_covers_every_source() -> None:
    """The winner is the first candidate that satisfies the rule, in rank order.

    A plain ``min`` over the tied candidates can be refused for one input
    order and accepted for another, which makes the merge order-dependent.
    The candidate that covers every source is kept instead, and a refusal
    carries no slug so it never depends on the input order either.
    """
    # The wider source names an owner the owner-only source does not, so the
    # identity rule would refuse the pair outright; here the wider source names
    # no owner and the narrowest candidate covers both, so the merge keeps it.
    merged = _merge(_doc(600, owner=None), _doc(644, owner="u1"))
    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 600
    assert merged.permission["owner_id"] is None
    # Reversed input order: the same plan, byte for byte.
    reversed_merge = _merge(_doc(644, owner="u1"), _doc(600, owner=None))
    assert reversed_merge.permission == merged.permission
    assert reversed_merge.content_hash == merged.content_hash


def test_the_merge_is_a_function_of_the_record_set_over_the_whole_sweep() -> None:
    """Pairs: every permutation of the same two inputs merges identically.

    The refusal text names the source that failed the reader-subset check, and
    the check runs in input order, so the comparison is over the outcome CLASS
    (merged document, or refused) rather than over the text.
    """
    for first, second in itertools.product(SWEEP_MODES, repeat=2):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        outcomes = set()
                        for order in itertools.permutations(((first, group_a, owner_a), (second, group_b, owner_b))):
                            inputs = [
                                _input(slug, _doc(mode, group=group, owner=owner))
                                for slug, (mode, group, owner) in zip(("aaa", "bbb"), order)
                            ]
                            try:
                                merged = merge_concept_records(inputs)
                                outcomes.add(("merged", repr(merged.permission), merged.content_hash))
                            except MergeConflict:
                                outcomes.add(("refused",))
                        assert len(outcomes) == 1, f"order-dependent merge for {order}"


def test_every_merged_reader_set_covers_every_source() -> None:
    """Pairs: a merged record admits only readers every source admits.

    The sweep asserts the plain form of the rule: every reader the merged
    record admits reaches the source. The stronger owner-matching form is what
    the policy applies when it CHOoses a candidate; a surviving merge can
    still pair an owner with a wider source that never named it, which is the
    substitution the identity rule refuses to choose rather than something the
    audience ranking alone can catch.
    """
    for first, second in itertools.product(SWEEP_MODES, repeat=2):
        for group_a in SWEEP_GROUPS:
            for owner_a in SWEEP_OWNERS:
                for group_b in SWEEP_GROUPS:
                    for owner_b in SWEEP_OWNERS:
                        inputs = [
                            _input("aaa", _doc(first, group=group_a, owner=owner_a)),
                            _input("bbb", _doc(second, group=group_b, owner=owner_b)),
                        ]
                        try:
                            merged = merge_concept_records(inputs)
                        except MergeConflict:
                            continue
                        for source in inputs:
                            assert (
                                reader_set_covers(merged.permission, source.plan.permission) is True
                            ), f"merged {merged.permission!r} does not cover source {source.plan.permission!r}"


# ── (f) the same rule through the service ───────────────────────────────────


class _AsyncTx:
    """A transaction handle usable as an async context manager."""

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class _FakeMemoryRepo:
    """A memory repository fake: ``fetch_memory_by_id`` replays stored rows."""

    def __init__(self, rows: dict[str, dict[str, Any]] | None = None) -> None:
        self.rows = dict(rows or {})

    async def fetch_memory_by_id(self, tx: Any, memory_id: str) -> dict[str, Any] | None:
        row = self.rows.get(memory_id)
        return {"archived_at": None, **row} if row is not None else None


class _FakeRecordRepo:
    """A compiled-record repository fake that records writes and deletes."""

    def __init__(self, records: list[dict[str, Any]], claims: dict[str, list[dict[str, Any]]]) -> None:
        self.records = list(records)
        self.claims = dict(claims)
        self.writes: list[dict[str, Any]] = []
        self.deletes: list[tuple[str, str]] = []

    async def list_records(self, tx: Any, *, namespace: str, state: Any = None, limit: Any = None):
        return list(self.records)

    async def list_record_sources(self, tx: Any, *, namespace: str, slug: str, limit: Any = None):
        return []

    async def list_claims(self, tx: Any, *, namespace: str, slug: str, limit: Any = None):
        return list(self.claims.get(slug, []))

    async def replace_record(self, tx: Any, **kwargs: Any) -> dict[str, Any]:
        self.writes.append(kwargs)
        return {"namespace": kwargs.get("namespace"), "slug": kwargs.get("slug"), "revision": 1}

    async def delete_record(self, tx: Any, *, namespace: str, slug: str) -> int:
        self.deletes.append((namespace, slug))
        self.records = [record for record in self.records if record["slug"] != slug]
        return 1


class _FakeBackend:
    """The ``transactional()`` source and repository exposure the compiler reads."""

    capabilities = frozenset({"pinakes_records"})

    def __init__(self, records: _FakeRecordRepo, memories: _FakeMemoryRepo) -> None:
        self.pinakes_records = records
        self.memories = memories

    def transactional(self, **kwargs: Any) -> _AsyncTx:
        return _AsyncTx()


def _claim_row(memory_id: str, text: str) -> dict[str, Any]:
    return {
        "claim_index": 0,
        "claim_text": text,
        "source_memory_ids": [memory_id],
        "quote": text,
        "source_span": "0-9",
        "quote_hash": normalize_content_hash(text),
        "source_hashes": [normalize_content_hash(text)],
    }


def _compiler(records: _FakeRecordRepo, memories: _FakeMemoryRepo) -> PinakesCompiler:
    return PinakesCompiler.from_backend(_FakeBackend(records, memories), None)


def test_the_service_refuses_a_merge_that_widens_the_reader_set() -> None:
    """A refused merge writes nothing and deletes nothing.

    The service reads the concept's records back, plans the merge and writes
    it; the refusal happens inside the plan, so no row is written and no
    folded record is deleted. The two records tie on the owner-only audience
    and disagree on ``owner_id`` — the identity rule refuses the pair — and
    the widening case (a private source's owner not named by a wider source)
    is refused by the same plan check the unit tests pin.
    """
    records = _FakeRecordRepo(
        records=[
            {
                "namespace": NS,
                "slug": "a",
                "subject": "Sky color",
                "revision": 1,
                "permission": _doc(600, owner="u1"),
            },
            {
                "namespace": NS,
                "slug": "b",
                "subject": "sky color",
                "revision": 2,
                "permission": _doc(600, owner="u2"),
            },
        ],
        claims={
            "a": [_claim_row("m1", "the sky is blue")],
            "b": [_claim_row("m2", "the sea is blue")],
        },
    )
    memories = _FakeMemoryRepo(
        {
            "m1": {"content": "the sky is blue", "content_hash": normalize_content_hash("the sky is blue")},
            "m2": {"content": "the sea is blue", "content_hash": normalize_content_hash("the sea is blue")},
        }
    )
    compiler = _compiler(records, memories)
    with pytest.raises(MergeConflict, match="disagree on owner_id"):
        asyncio.run(compiler.merge_concept(namespace=NS, concept_key=normalize_concept_key("Sky color")))
    assert records.writes == []
    assert records.deletes == []


def test_the_sqlite_engine_keeps_a_merge_that_narrows(tmp_path) -> None:
    """The rule holds through a real engine, not only through the fakes.

    Two records for one concept — one private, one world-readable — merge to
    the private document, the claims of both are kept, and the folded record
    is the only one the concept keeps.
    """

    async def _run(backend: SqliteBackend) -> tuple[Any, list[dict[str, Any]]]:
        compiler = PinakesCompiler.from_backend(backend, None)
        repo = backend.pinakes_records
        async with backend.transactional() as tx:
            await repo.replace_record(
                tx,
                namespace=NS,
                slug="private",
                subject="Sky color",
                gist=None,
                body=None,
                entities=[],
                valid_from=None,
                valid_until=None,
                confidence=0.5,
                content_hash="h1",
                permission=_doc(600, owner="u1"),
                compiler_version="pinakes-compiler-1",
                claims=[_claim_row("m1", "the sky is blue")],
                sources=[
                    {"source_memory_id": "m1", "source_version": 1, "content_hash": normalize_content_hash("x")}
                ],
                expected_revision=None,
            )
            await repo.replace_record(
                tx,
                namespace=NS,
                slug="public",
                subject="sky color",
                gist=None,
                body=None,
                entities=[],
                valid_from=None,
                valid_until=None,
                confidence=0.6,
                content_hash="h2",
                permission=_doc(644, owner="u1"),
                compiler_version="pinakes-compiler-1",
                claims=[_claim_row("m2", "the sea is blue")],
                sources=[
                    {"source_memory_id": "m2", "source_version": 1, "content_hash": normalize_content_hash("y")}
                ],
                expected_revision=None,
            )
        # The merge opens its own transaction: the writes above are committed
        # before it reads the concept back.
        merged = await compiler.merge_concept(namespace=NS, concept_key=normalize_concept_key("Sky color"))
        async with backend.transactional() as tx:
            kept = await repo.list_records(tx, namespace=NS)
        return merged, kept

    backend = SqliteBackend(tmp_path / "pinakes-merge.db", SimpleNamespace())
    merged, kept = asyncio.run(_open_and_run(backend, _run))
    assert merged is not None
    assert merged.slug == "private"
    assert merged.permission is not None
    assert merged.permission["permission_mode"] == 600
    assert len(merged.claims) == 2
    assert [record["slug"] for record in kept] == ["private"]


async def _open_and_run(backend: SqliteBackend, body: Any) -> Any:
    """Open the SQLite engine, run ``body`` over it, close it again."""
    await backend.open()
    try:
        return await body(backend)
    finally:
        await backend.close()
