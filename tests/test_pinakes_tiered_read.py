"""Fake-based unit tests for the tiered, token-budgeted compiled-record read.

Runs everywhere — no database, no DSN, no network. The storage layer is a
fake that mirrors the ``CompiledRecordRepository`` contract the real engines
implement, so the tier selection, the budget arithmetic, the cut reporting
and the namespace fence are exercised against deterministic rows.

The live-engine arms (every engine whose DSN is set) are in
``tests/persistence/test_pinakes_tiered_read_contract.py``.
"""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

import mnemos.mcp.tools.pinakes as pinakes_tool
from mnemos.core.auth_context import UserContext
from mnemos.core.tokens import estimate_tokens
from mnemos.domain.pinakes.tiered_read import (
    DEFAULT_TOKEN_BUDGET,
    MAX_RECORDS_PER_READ,
    MAX_TOKEN_BUDGET,
    _column_text,
    _prepare,
    read_compiled_records,
    resolve_read_scope,
)
from mnemos.persistence.base import PINAKES_RECORDS_CAPABILITY, BackendCapabilityMissing

# ── the fake storage layer ───────────────────────────────────────────────────


class FakeRecordsRepo:
    """An in-memory stand-in for ``CompiledRecordRepository``.

    Serves the four reads the verb uses (``list_records``, ``list_claims``,
    ``list_record_sources``) from fixed rows; every other method is absent
    on purpose — a verb that reached for a write path would fail here. The
    ``list_records`` fake applies the ``state`` / ``states`` narrowing the
    real engines apply in the query itself, so the fakes exercise the same
    contract: rows a window's state narrowing excludes are never read into
    the window.
    """

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows if rows is not None else []
        self.claims: dict[str, list[dict[str, Any]]] = {}
        self.sources: dict[str, list[dict[str, Any]]] = {}
        self.listed: list[dict[str, Any]] = []

    async def list_records(
        self,
        tx: Any,
        *,
        namespace: str,
        state: str | None = None,
        states: Sequence[str] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        self.listed.append({"namespace": namespace, "state": state, "states": states, "limit": limit})
        rows = [row for row in self.rows if row["namespace"] == namespace]
        if state is not None and states is not None:
            # The same agreement check the repository helper applies: a
            # read that narrows to one state through both arguments must
            # not name a different set through the other.
            if state not in states:
                raise ValueError("state and states disagree")
        if states is not None:
            allowed = set(states)
            rows = [row for row in rows if row.get("state") in allowed]
        if state is not None:
            rows = [row for row in rows if row.get("state") == state]
        rows = sorted(rows, key=lambda row: str(row.get("slug") or ""))
        if limit is not None:
            rows = rows[:limit]
        return [dict(row) for row in rows]

    async def list_claims(
        self, tx: Any, *, namespace: str, slug: str, limit: int | None = None
    ) -> list[dict[str, Any]]:
        rows = self.claims.get(f"{namespace}/{slug}", [])
        return [dict(row) for row in rows]

    async def list_record_sources(
        self, tx: Any, *, namespace: str, slug: str, limit: int | None = None
    ) -> list[dict[str, Any]]:
        rows = self.sources.get(f"{namespace}/{slug}", [])
        return [dict(row) for row in rows]


class FakeBackend:
    """A facade double that advertises the compiled-record capability."""

    def __init__(self, repo: FakeRecordsRepo) -> None:
        self.pinakes_records = repo

    @property
    def capabilities(self) -> set[str]:
        return {PINAKES_RECORDS_CAPABILITY}

    @asynccontextmanager
    async def transactional(self, **_kwargs: Any):
        yield SimpleNamespace()


class NoCapabilityBackend:
    """A facade double that does NOT advertise the capability."""

    @property
    def capabilities(self) -> set[str]:
        return set()


# ── fixture rows ─────────────────────────────────────────────────────────────


def _row(slug: str, *, namespace: str = "corpus", **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "namespace": namespace,
        "slug": slug,
        "subject": f"Subject {slug}",
        "gist": f"One-line gist for {slug}.",
        "body": f"Full body text for {slug}. " * 10,
        "entities": '["a"]',
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.75,
        "state": "compiled",
        "stale_at": None,
        "revision": 1,
        "content_hash": "h" * 64,
        "permission": None,
        "compiler_version": "compiler-1",
        "compiled_at": None,
        "updated_at": None,
    }
    row.update(overrides)
    return row


def _backend_with_rows(rows: list[dict[str, Any]]) -> FakeBackend:
    repo = FakeRecordsRepo(rows)
    for row in rows:
        key = f"{row['namespace']}/{row['slug']}"
        repo.claims[key] = [
            {
                "namespace": row["namespace"],
                "slug": row["slug"],
                "claim_index": 0,
                "claim_text": f"Claim text for {row['slug']}.",
                "source_memory_ids": ["mem-0"],
            }
        ]
        repo.sources[key] = [
            {
                "namespace": row["namespace"],
                "slug": row["slug"],
                "source_memory_id": "mem-0",
                "source_version": 3,
                "content_hash": "c" * 64,
            }
        ]
    return FakeBackend(repo)


# ── estimator ────────────────────────────────────────────────────────────────


def test_estimator_is_deterministic_and_neutral() -> None:
    text = "the quick brown fox jumps over the lazy dog 0123456789"
    first = estimate_tokens(text)
    assert first == estimate_tokens(text)
    assert first > 0
    assert estimate_tokens("") == 0
    assert estimate_tokens("   \n\t ") == 0


def test_estimator_counts_cjk_per_character() -> None:
    assert estimate_tokens("日本語") == 3
    assert estimate_tokens("mnemos") == 1
    assert estimate_tokens("a b c") == 3


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # A word run and a punctuation run are separate tokens; whitespace
        # separates runs and is not counted.
        ("hello, world", 3),
        # A bracketed symbol run is ONE token, not one per character.
        ("[REDACTED]", 3),
        # A bare punctuation run is ONE token (the module contract).
        ("--", 1),
        ("...", 1),
        ("!?", 1),
        # Whitespace-only text counts nothing.
        ("", 0),
        ("   \n\t ", 0),
        # A word, then punctuation, then another word, with no separator.
        ("word-1", 3),
        ("a, b", 3),
        # Compact JSON: every key, number and string word is a token, and
        # the structural punctuation runs each count once.
        ('{"a":1}', 5),
        ('{"slug":"alpha"}', 5),
        # CJK characters are one token each and never merge into a run.
        ("日本語", 3),
        ("mnemos", 1),
        ("a b c", 3),
        # A plain sentence: nine words plus the final period run.
        ("the quick brown fox jumps over the lazy dog", 9),
        ("the quick brown fox.", 5),
        # Digits are word characters: one run, one token.
        ("0123456789", 1),
        ("v2", 1),
        # An underscore joins a word run; it never splits it.
        ("mnemos_core", 1),
    ],
)
def test_estimator_counts_runs_not_characters(text: str, expected: int) -> None:
    """The documented rule, table-driven: runs count, characters do not."""
    assert estimate_tokens(text) == expected


def test_estimator_counts_the_compact_json_wire_form() -> None:
    """The budgeted form: the exact compact JSON the read counts over.

    ``_render`` serializes a tier payload with sorted keys and compact
    separators; the estimate must count every key, number and string word
    of that form so the budget never lets through more than it counted.
    """
    from mnemos.domain.pinakes.tiered_read import _index_entry, _render

    row = {
        "namespace": "corpus",
        "slug": "alpha",
        "subject": "Subject alpha",
        "gist": "One-line gist.",
        "body": "Full body.",
        "revision": 1,
        "state": "compiled",
    }
    text = _render(_index_entry(row))
    # Every character class of the wire form is counted: the structural
    # punctuation runs ("{", "}, ", ":") and every word run (the three
    # keys, the slug, the title's two words, the revision number).
    assert text == '{"revision":1,"slug":"alpha","title":"Subject alpha"}'
    assert estimate_tokens(text) == 14


# ── namespace fence ──────────────────────────────────────────────────────────


def test_root_may_name_any_namespace() -> None:
    root = UserContext("root", [], "root", "home", True)
    assert resolve_read_scope("other-corpus", root) == "other-corpus"


def test_non_root_may_name_only_its_own_namespace() -> None:
    member = UserContext("alice", [], "member", "alice-ns", True)
    assert resolve_read_scope("alice-ns", member) == "alice-ns"
    with pytest.raises(PermissionError):
        resolve_read_scope("bob-ns", member)


def test_principal_less_caller_may_name_no_namespace() -> None:
    with pytest.raises(PermissionError):
        resolve_read_scope("any-corpus", None)


def test_omitted_namespace_reads_the_callers_own() -> None:
    member = UserContext("alice", [], "member", "alice-ns", True)
    assert resolve_read_scope(None, member) == "alice-ns"
    root = UserContext("root", [], "root", "home", True)
    assert resolve_read_scope(None, root) == "home"


def test_principal_less_caller_without_a_namespace_is_refused() -> None:
    with pytest.raises(PermissionError):
        resolve_read_scope(None, None)


# ── tier selection and budget arithmetic ─────────────────────────────────────


@pytest.mark.asyncio
async def test_highest_affordable_tier_is_served() -> None:
    rows = [_row("alpha"), _row("beta")]
    backend = _backend_with_rows(rows)
    # A generous budget serves the full tier.
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET)
    assert result["tier"] == 2
    assert result["count"] == 2
    assert result["cut"] == []
    assert result["tokens_used"] <= MAX_TOKEN_BUDGET
    items = result["items"]
    assert items[0]["slug"] == "alpha"
    assert "gist" in items[0]
    assert "body" in items[0]
    assert items[0]["claims"][0]["claim_text"]
    assert items[0]["sources"][0]["source_memory_id"] == "mem-0"


@pytest.mark.asyncio
async def test_explicit_tier_is_served_at_that_tier() -> None:
    backend = _backend_with_rows([_row("alpha")])
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, tier=0)
    assert result["tier"] == 0
    item = result["items"][0]
    assert set(item) == {"slug", "title", "revision"}
    assert "gist" not in item
    assert "body" not in item

    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, tier=1)
    assert result["tier"] == 1
    item = result["items"][0]
    assert "gist" in item
    assert "body" not in item


@pytest.mark.asyncio
async def test_a_record_that_does_not_fit_is_cut_not_clipped() -> None:
    from mnemos.domain.pinakes.tiered_read import _full_entry, _index_entry, _render, _summary_entry

    small = _row("alpha", gist="short gist.")
    large = _row("beta", body="x " * 5000, gist="a long gist that will not fit. " * 50)
    backend = _backend_with_rows([small, large])

    # The sizes the verb counts, computed the same way the verb counts them.
    small_claims = backend.pinakes_records.claims["corpus/alpha"]
    small_sources = backend.pinakes_records.sources["corpus/alpha"]
    full_alpha_t2 = estimate_tokens(_render(_full_entry(small, small_claims, small_sources)))
    summary_alpha_t1 = estimate_tokens(_render(_summary_entry(small)))
    index_alpha_t0 = estimate_tokens(_render(_index_entry(small)))

    # A budget that carries the small record's summary but not its full
    # record, and cannot carry the large record at any tier.
    budget = summary_alpha_t1 + 2
    assert budget >= index_alpha_t0
    assert budget < full_alpha_t2

    result = await read_compiled_records(backend, namespace="corpus", budget=budget)

    # The largest record does not fit; the read falls to the highest tier
    # that does, and the cut list names what the budget dropped.
    assert result["tier"] in (0, 1)
    served_slugs = [item["slug"] for item in result["items"]]
    assert "alpha" in served_slugs
    cut_slugs = [entry["slug"] for entry in result["cut"]]
    assert "beta" in cut_slugs
    assert result["tokens_used"] <= result["budget"]
    # Nothing was clipped: the served summary carries the whole gist.
    alpha = next(item for item in result["items"] if item["slug"] == "alpha")
    if result["tier"] >= 1:
        assert alpha["gist"] == "short gist."


@pytest.mark.asyncio
async def test_every_cut_item_is_named_and_tokens_stay_under_budget() -> None:
    rows = [_row(f"slug-{index}") for index in range(8)]
    backend = _backend_with_rows(rows)
    result = await read_compiled_records(backend, namespace="corpus", budget=30)
    assert result["tokens_used"] <= 30
    served = {item["slug"] for item in result["items"]}
    cut = {entry["slug"] for entry in result["cut"]}
    assert served | cut == {row["slug"] for row in rows}
    assert not (served & cut)


@pytest.mark.asyncio
async def test_empty_corpus_is_an_empty_result() -> None:
    backend = _backend_with_rows([])
    result = await read_compiled_records(backend, namespace="corpus", budget=1000)
    assert result["tier"] == 0
    assert result["items"] == []
    assert result["cut"] == []
    assert result["tokens_used"] == 0
    assert result["truncated"] is False


@pytest.mark.asyncio
async def test_unservable_states_are_skipped_not_cut() -> None:
    rows = [
        _row("fresh", state="published"),
        _row("quarantined", state="quarantined"),
        _row("candidate", state="candidate"),
    ]
    backend = _backend_with_rows(rows)
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET)
    assert [item["slug"] for item in result["items"]] == ["fresh"]
    assert result["cut"] == []


@pytest.mark.asyncio
async def test_state_narrows_the_window() -> None:
    rows = [_row("a", state="compiled"), _row("b", state="published")]
    backend = _backend_with_rows(rows)
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, state="published")
    assert [item["slug"] for item in result["items"]] == ["b"]
    assert backend.pinakes_records.listed[-1]["state"] == "published"


@pytest.mark.asyncio
async def test_limit_bounds_the_window_and_reports_truncation() -> None:
    rows = [_row(f"slug-{index}") for index in range(5)]
    backend = _backend_with_rows(rows)
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, limit=2)
    assert result["truncated"] is True
    assert result["count"] == 2


@pytest.mark.asyncio
async def test_the_window_is_narrowed_to_servable_states_in_the_query() -> None:
    """A window of unservable rows must not hide the servable rows past it.

    The corpus carries more unservable rows than the limit, sorting ahead of
    the servable ones. The state narrowing is applied by the repository
    query, so the window fills with servable rows only: the read serves them
    and names the stop with ``truncated`` instead of returning nothing.
    """
    # Slugs sort z-first, so every unservable row lands in the window before
    # any servable row when the narrowing is not applied in the query.
    rows = [_row(f"z-unservable-{index}", state="candidate") for index in range(4)]
    rows += [_row("quarantined-one", state="quarantined"), _row("stale-one", state="stale")]
    rows += [_row("a-servable-1", state="compiled"), _row("a-servable-2", state="published")]
    backend = _backend_with_rows(rows)

    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, limit=2)

    assert [item["slug"] for item in result["items"]] == ["a-servable-1", "a-servable-2"]
    assert result["cut"] == []
    # The window stopped at the limit of servable rows: the flag says the
    # read may not have seen the whole corpus.
    assert result["truncated"] is True
    # The narrowing reached the repository: the read asked for the servable
    # states, so unservable rows were never read into the window.
    call = backend.pinakes_records.listed[-1]
    assert call["states"] == ["compiled", "published", "verified"]
    assert call["state"] is None


@pytest.mark.asyncio
async def test_the_window_reports_no_truncation_when_every_servable_row_fit() -> None:
    """The truncation flag stays honest once the servable rows all fit."""
    rows = [_row(f"z-unservable-{index}", state="candidate") for index in range(4)]
    rows += [_row("a-servable-1", state="compiled")]
    backend = _backend_with_rows(rows)

    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET, limit=2)

    assert [item["slug"] for item in result["items"]] == ["a-servable-1"]
    assert result["truncated"] is False


@pytest.mark.asyncio
async def test_invalid_inputs_are_refused() -> None:
    backend = _backend_with_rows([_row("alpha")])
    with pytest.raises(ValueError):
        await read_compiled_records(backend, namespace="corpus", budget=0)
    with pytest.raises(ValueError):
        await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET + 1)
    with pytest.raises(ValueError):
        await read_compiled_records(backend, namespace="corpus", tier=3)
    with pytest.raises(ValueError):
        await read_compiled_records(backend, namespace="corpus", state="quarantined")
    with pytest.raises(ValueError):
        await read_compiled_records(backend, namespace="corpus", limit=MAX_RECORDS_PER_READ + 1)


@pytest.mark.asyncio
async def test_backend_without_the_capability_fails_with_the_capability_error() -> None:
    with pytest.raises(BackendCapabilityMissing):
        await read_compiled_records(NoCapabilityBackend(), namespace="corpus", budget=1000)


@pytest.mark.asyncio
async def test_default_budget_is_the_documented_default() -> None:
    backend = _backend_with_rows([_row("alpha")])
    result = await read_compiled_records(backend, namespace="corpus")
    assert result["budget"] == DEFAULT_TOKEN_BUDGET


@pytest.mark.asyncio
async def test_read_goes_through_the_namespace_it_was_given() -> None:
    backend = _backend_with_rows([_row("alpha", namespace="corpus-a"), _row("beta", namespace="corpus-b")])
    result = await read_compiled_records(backend, namespace="corpus-b", budget=MAX_TOKEN_BUDGET)
    assert [item["slug"] for item in result["items"]] == ["beta"]
    assert backend.pinakes_records.listed[-1]["namespace"] == "corpus-b"


# ── column decoding and tier payload strictness ──────────────────────────────


def test_column_text_treats_an_undecodable_column_as_absent() -> None:
    # The same policy the persistence layer's document decoder applies: a
    # corrupted column is treated as absent, never as a raw blob, and never
    # as a failure that takes down the whole read.
    assert _column_text(None) is None
    assert _column_text("text") == "text"
    assert _column_text(b"valid utf-8") == "valid utf-8"
    assert _column_text(bytearray(b"valid utf-8")) == "valid utf-8"
    assert _column_text(b"\xff\xfe invalid") is None
    assert _column_text(object()) is None


def test_prepared_payload_only_serves_the_declared_tiers() -> None:
    prepared = _prepare(_row("alpha"), claims=[], sources=[])
    assert prepared.payload(0) == prepared.index
    assert prepared.payload(1) == prepared.summary
    assert prepared.payload(2) == prepared.full
    # An out-of-range tier is a caller defect: refused, never silently
    # served as some other tier.
    with pytest.raises(ValueError):
        prepared.payload(-1)
    with pytest.raises(ValueError):
        prepared.payload(3)


@pytest.mark.asyncio
async def test_an_undecodable_column_does_not_fail_the_read() -> None:
    # One corrupted column in a batch must not take down the whole read:
    # the column is treated as absent and the record still is.
    row = _row("alpha", subject=b"\xff\xfe corrupted")
    backend = _backend_with_rows([row])
    result = await read_compiled_records(backend, namespace="corpus", budget=MAX_TOKEN_BUDGET)
    assert result["count"] == 1
    item = result["items"][0]
    # The corrupted subject falls back to the slug, as the index entry does.
    assert item["title"] == "alpha"


def test_a_malformed_claim_or_source_entry_is_skipped_not_crashing() -> None:
    # A claim or provenance entry that is not a mapping (a malformed row a
    # driver handed back) is skipped rather than crashing the read: the
    # record's other claims and its body still serve.
    from mnemos.domain.pinakes.tiered_read import _full_entry

    row = _row("alpha", body="full body text")
    claims = [
        {"claim_index": 0, "claim_text": "first claim", "source_memory_ids": ["m1"]},
        "not-a-mapping",  # malformed — skipped
        {"claim_index": 2, "claim_text": "third claim", "source_memory_ids": ["m2"]},
    ]
    sources = [
        {"source_memory_id": "m1", "source_version": "v1", "content_hash": "h1"},
        42,  # malformed — skipped
    ]
    entry = _full_entry(row, claims, sources)
    # The two well-formed claims serve; the malformed one is absent.
    assert len(entry["claims"]) == 2
    assert entry["claims"][0]["claim_text"] == "first claim"
    assert entry["claims"][1]["claim_text"] == "third claim"
    # The well-formed source serves; the malformed one is absent.
    assert len(entry["sources"]) == 1
    assert entry["sources"][0]["source_memory_id"] == "m1"


# ── the read_records MCP tool: the found flag ────────────────────────────────


async def _read_records(monkeypatch, response: dict[str, Any], user: UserContext | None) -> dict[str, Any]:
    """Drive ``tool_read_records`` with the REST boundary faked."""
    monkeypatch.setattr(pinakes_tool, "_rest_get", AsyncMock(return_value=response))
    return await pinakes_tool.tool_read_records(namespace="corpus", user=user)


@pytest.mark.asyncio
async def test_read_records_reports_found_when_the_corpus_holds_a_served_record(monkeypatch) -> None:
    """A corpus with a served record is found, as documented."""
    member = UserContext("alice", [], "member", "corpus", True)
    response = {
        "items": [{"slug": "alpha", "title": "Subject alpha", "revision": 1}],
        "cut": [],
        "tier": 0,
        "budget": 2000,
        "tokens_used": 14,
        "count": 1,
        "truncated": False,
    }
    result = await _read_records(monkeypatch, response, member)
    assert result["found"] is True
    assert result["records"] == response["items"]


@pytest.mark.asyncio
async def test_read_records_reports_found_when_every_record_was_cut(monkeypatch) -> None:
    """A corpus whose servable records were all cut is found, not empty.

    The budget cut every servable record and named them in ``cut``; that is
    a corpus with records, not an empty one — ``found`` must not collapse
    it onto the empty-corpus answer while the cut list names the records.
    """
    member = UserContext("alice", [], "member", "corpus", True)
    response = {
        "items": [],
        "cut": [{"slug": "alpha", "reason": "budget", "tier": 0}],
        "tier": 0,
        "budget": 5,
        "tokens_used": 0,
        "count": 0,
        "truncated": False,
    }
    result = await _read_records(monkeypatch, response, member)
    assert result["found"] is True
    assert result["cut"] == response["cut"]
    assert result["records"] == []


@pytest.mark.asyncio
async def test_read_records_reports_not_found_for_an_empty_corpus(monkeypatch) -> None:
    """An empty corpus (no items, no cuts) is the only not-found answer."""
    member = UserContext("alice", [], "member", "corpus", True)
    response = {
        "items": [],
        "cut": [],
        "tier": 0,
        "budget": 2000,
        "tokens_used": 0,
        "count": 0,
        "truncated": False,
    }
    result = await _read_records(monkeypatch, response, member)
    assert result["found"] is False
    assert result["records"] == []
    assert result["cut"] == []


@pytest.mark.asyncio
async def test_read_records_never_reads_rest_for_a_scope_it_cannot_resolve(monkeypatch) -> None:
    """A principal-less transport naming a namespace is refused before REST.

    The fence refuses the read before any REST call is made — there is no
    identity to compare the named corpus against, so there is no safe scope
    — and the refusal surfaces to the caller as the refusal itself.
    """
    get = AsyncMock()
    monkeypatch.setattr(pinakes_tool, "_rest_get", get)
    with pytest.raises(PermissionError):
        await pinakes_tool.tool_read_records(namespace="corpus", user=None)
    get.assert_not_awaited()
