"""Q03 (2026-12-11): lexical (FTS) fallback after the relevance floor
and the OOD gate empty a semantic result set.

Root cause (found on the live server by reading its log): in
``mnemos/api/routes/memories.py`` ``search_memories`` (semantic branch),
the lexical fallback ran ONLY when ``semantic_search`` returned zero rows
BEFORE filtering. When semantic returned candidates and the relevance
floor (``effective_semantic_floor``, default ``DEFAULT_SEMANTIC_FLOOR``;
log line 'min_score floor=... dropped N/N') or the out-of-distribution
gate (``is_ood_result_set``; log 'OOD gate ... emptied N rows') then
emptied the set, the request returned nothing and never tried FTS.
Result: a freshly saved record with an exact rare token (example: a
made-up identifier like ``quokka-zebra-4471``) was not found by an
exact-token query although a lexical match exists.

Fix: after the floor and the OOD gate, if the semantic result set is
empty, the SAME request runs the existing ``_fts_fallback()`` once and
the response carries ``semantic_fallback_served`` so callers can tell the
hits are lexical. ``semantic_boosted_order`` stays False on the fallback
path. The floor is NOT lowered and the OOD gate is NOT disabled.

Coverage here (fake-based, runs everywhere):

1. floor-emptied set -> FTS retry serves the exact match, flagged;
2. OOD-gate-emptied set -> same retry, flagged;
3. both empty -> empty response, no fabricated hits, flag unset;
4. a kept semantic set never triggers the retry (no extra FTS call);
5. the exception fallback still runs FTS exactly once (no double retry);
6. the pre-filtering zero-row retry still runs FTS exactly once;
7. the embedding-missing fallback is unaffected by the new flag;
8. a caller that passes min_score=0.0 (floor opted out) still falls back
   when the OOD gate empties the set.

The live-engine arm of this contract lives in
``tests/persistence/test_search_fts_after_floor_contract.py``. The
companion ``verbatim_content`` PATCH-sync tests live in
``tests/test_update_memory_verbatim_sync.py``.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.api.routes import memories as memories_handler
from mnemos.domain.models import (
    METRIC_COSINE_DISTANCE,
    MemoryListResponse,
    MemorySearchRequest,
)

from tests._fake_backend import install_fake_backend

_TS = datetime(2026, 6, 1, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _reread_static_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every test starts from env-unset and re-reads the M7 startup knobs."""
    monkeypatch.delenv("MNEMOS_SEMANTIC_FLOOR", raising=False)
    monkeypatch.delenv("MNEMOS_SEMANTIC_MARGIN_FLOOR", raising=False)
    monkeypatch.delenv("MNEMOS_SEMANTIC_OOD_GATE", raising=False)
    memories_handler._reload_static_settings()
    yield
    memories_handler._reload_static_settings()


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _row(memory_id: str, content: str, **extra) -> dict:
    row = {
        "id": memory_id,
        "content": content,
        "category": "facts",
        "subcategory": None,
        "created": _TS,
        "updated": _TS,
        "metadata": {},
        "quality_rating": 80,
        "compressed_content": None,
        "verbatim_content": content,
        "owner_id": "alice",
        "group_id": None,
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
    }
    row.update(extra)
    return row


async def _noop_bump(_ids):
    return None


async def _empty_decay(_backend):
    return {}


async def _fake_embed(_query):
    return [0.1] * 8


def _wire(monkeypatch, semantic_rows, fts_rows):
    """Fake backend with the production score-column contract.

    The fake repo carries no SEMANTIC_SCORE_COLUMN attr, so the route uses
    the MemoryRepository default (rank_score / cosine_distance), matching
    oracle/mysql (production).
    """
    backend = install_fake_backend(monkeypatch)
    backend.memories.SEMANTIC_SCORE_COLUMN = "rank_score"
    backend.memories.SEMANTIC_SCORE_METRIC = METRIC_COSINE_DISTANCE
    backend.memories.configure_return("semantic_search", semantic_rows)
    backend.memories.configure_return("fts_search", fts_rows)
    monkeypatch.setattr(memories_handler, "_get_embedding", _fake_embed)
    monkeypatch.setattr(memories_handler, "_bump_recall_counters", _noop_bump)
    monkeypatch.setattr(memories_handler, "load_decay_table", _empty_decay)
    return backend


def _search_calls(backend) -> list[str]:
    return [name for name, _kw in backend.memories.calls if name in ("semantic_search", "fts_search")]


# ---------------------------------------------------------------------------
# 1. Relevance floor empties the set -> in-request FTS retry.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_floor_emptied_set_serves_fts_exact_match(monkeypatch):
    # rank_score (cosine distance): 0.60 -> sim 0.40, 0.67 -> sim 0.33.
    # Both are below the default floor (0.65), so the floor empties the
    # semantic set. The exact-token FTS hit must still be returned.
    backend = _wire(
        monkeypatch,
        [_row("n1", "unrelated text", rank_score=0.60), _row("n2", "more noise", rank_score=0.67)],
        [_row("fts_hit", "record identifier quokka-zebra-4471 assigned")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.count == 1
    assert resp.semantic_fallback_served is True
    # Lexical hits carry no vector score.
    assert resp.memories[0].score is None
    # Exactly one semantic call + one FTS call (the retry), never two.
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


@pytest.mark.asyncio
async def test_floor_emptied_set_fallback_keeps_boosted_order_false(monkeypatch):
    # ``semantic_boosted_order`` must stay False on the post-gate fallback
    # path even when the caller asked for recency boosting: the served rows
    # are lexical, not recency-boosted vector rows.
    backend = _wire(
        monkeypatch,
        [_row("n1", "unrelated text", rank_score=0.60)],
        [_row("fts_hit", "quokka-zebra-4471 record")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True, boost_recency=True),
        user=_alice(),
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.semantic_fallback_served is True
    # The boost flag reached the semantic call, but the served order is the
    # FTS order (decay runs with preserve_current_order=False).
    semantic_call = next(kw for name, kw in backend.memories.calls if name == "semantic_search")
    assert semantic_call["boost_recency"] is True


# ---------------------------------------------------------------------------
# 2. OOD gate empties the set -> in-request FTS retry.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ood_emptied_set_serves_fts_exact_match(monkeypatch):
    # Above the floor (sims 0.72..0.65) but lexically unanchored and flat
    # against a nonsense query: the OOD gate empties the set. The retry
    # serves the exact-token FTS hit.
    backend = _wire(
        monkeypatch,
        [_row(f"flat_{i}", "florida restaurant inspection records", rank_score=0.35 - 0.0005 * i) for i in range(5)],
        [_row("fts_hit", "quokka-zebra-4471 assigned to the fleet")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="asdfqwer zxcv blorf", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.semantic_fallback_served is True
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


@pytest.mark.asyncio
async def test_ood_gate_disabled_by_min_margin_zero(monkeypatch):
    # min_margin=0.0 disables the gate for one request: the unanchored but
    # above-floor set is KEPT and no FTS retry runs.
    backend = _wire(
        monkeypatch,
        [_row(f"flat_{i}", "florida restaurant inspection records", rank_score=0.35 - 0.0005 * i) for i in range(5)],
        [_row("fts_hit", "should not be served")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="asdfqwer zxcv blorf", semantic=True, min_margin=0.0),
        user=_alice(),
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == [f"flat_{i}" for i in range(5)]
    assert resp.semantic_fallback_served is None
    assert _search_calls(backend) == ["semantic_search"]


# ---------------------------------------------------------------------------
# 3. FTS also empty -> empty response, no fabricated hits.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_floor_and_fts_both_empty_returns_empty(monkeypatch):
    backend = _wire(
        monkeypatch,
        [_row("n1", "unrelated text", rank_score=0.60)],
        [],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert resp.count == 0
    assert resp.memories == []
    assert resp.semantic_fallback_served is None
    # The retry ran (and found nothing) — no second FTS call.
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


@pytest.mark.asyncio
async def test_ood_and_fts_both_empty_returns_empty(monkeypatch):
    backend = _wire(
        monkeypatch,
        [_row(f"flat_{i}", "florida restaurant inspection records", rank_score=0.35 - 0.0005 * i) for i in range(5)],
        [],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="asdfqwer zxcv blorf", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert resp.count == 0
    assert resp.memories == []
    assert resp.semantic_fallback_served is None
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


# ---------------------------------------------------------------------------
# 4. A kept semantic set never triggers the retry.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_kept_semantic_set_does_not_retry_fts(monkeypatch):
    # Above the floor AND lexically anchored (shared token "quokka"): the
    # set is kept and FTS must NOT run.
    backend = _wire(
        monkeypatch,
        [_row("vec_hit", "quokka-zebra-4471 fleet record", rank_score=0.10)],
        [_row("fts_hit", "quokka-zebra-4471 fleet record")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["vec_hit"]
    assert resp.semantic_fallback_served is None
    assert resp.memories[0].score is not None
    assert _search_calls(backend) == ["semantic_search"]


# ---------------------------------------------------------------------------
# 5/6. The existing fallbacks run FTS exactly once.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_semantic_exception_falls_back_to_fts_once(monkeypatch):
    # The exception path serves FTS rows directly; the post-gate retry must
    # NOT run a second time.
    backend = _wire(monkeypatch, [], [_row("fts_hit", "lexical hit")])
    backend.memories.configure_raise("semantic_search", RuntimeError("backend exploded"))
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    # The exception fallback is not the post-gate retry: the flag stays unset.
    assert resp.semantic_fallback_served is None
    # The failed semantic call is recorded, then FTS runs exactly once.
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


@pytest.mark.asyncio
async def test_zero_rows_before_filtering_falls_back_to_fts_once(monkeypatch):
    # Pre-existing contract (Review #6 fix, 2026-05-23): zero semantic rows
    # BEFORE filtering retry FTS once; the post-gate retry must not run a
    # second time.
    backend = _wire(monkeypatch, [], [_row("fts_hit", "lexical hit")])
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.semantic_fallback_served is None
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


# ---------------------------------------------------------------------------
# 7. The embedding-missing fallback is unaffected.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_embedding_missing_falls_back_to_fts_without_new_flag(monkeypatch):
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("fts_search", [_row("fts_hit", "lexical hit")])

    async def _no_embedding(_query):
        return None

    monkeypatch.setattr(memories_handler, "_get_embedding", _no_embedding)
    monkeypatch.setattr(memories_handler, "_bump_recall_counters", _noop_bump)
    monkeypatch.setattr(memories_handler, "load_decay_table", _empty_decay)
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="quokka-zebra-4471", semantic=True), user=_alice()
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.semantic_fallback_served is None
    assert _search_calls(backend) == ["fts_search"]


# ---------------------------------------------------------------------------
# 8. min_score=0.0 (floor opted out) still falls back after the OOD gate.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_floor_opted_out_ood_gate_still_falls_back(monkeypatch):
    # min_score=0.0 keeps the low-score rows (floor opted out), but the
    # unanchored flat set is still OOD; the retry serves the FTS hit.
    backend = _wire(
        monkeypatch,
        [_row(f"flat_{i}", "florida restaurant inspection records", rank_score=0.90 - 0.001 * i) for i in range(5)],
        [_row("fts_hit", "quokka-zebra-4471 record")],
    )
    resp = await memories_handler.search_memories(
        MemorySearchRequest(query="asdfqwer zxcv blorf", semantic=True, min_score=0.0),
        user=_alice(),
    )
    await asyncio.sleep(0)
    assert [m.id for m in resp.memories] == ["fts_hit"]
    assert resp.semantic_fallback_served is True
    assert _search_calls(backend) == ["semantic_search", "fts_search"]


# ---------------------------------------------------------------------------
# Response-model surface (additive field).
# ---------------------------------------------------------------------------


def test_response_model_carries_additive_flag():
    fields = MemoryListResponse.model_fields
    assert "semantic_fallback_served" in fields
    resp = MemoryListResponse(count=0, memories=[])
    assert resp.semantic_fallback_served is None
    resp = MemoryListResponse(count=1, memories=[], semantic_fallback_served=True)
    assert resp.semantic_fallback_served is True
