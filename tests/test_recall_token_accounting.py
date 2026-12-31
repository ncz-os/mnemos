"""Recall token accounting (roadmap 8.1 — measurement only).

Covers the four deliverables:

* the accounting module records per-call token totals split by source type
  (raw memories, PINAKES compiled records, compressed variants), the item
  count of each, and whether a token budget truncated the result;
* the search and rehydrate paths feed the recorder without changing a
  recall result or ordering;
* ``GET /admin/recall-stats`` returns totals and p50/p95 per source over a
  window and is admin-only (``require_root``);
* no memory content or query text is ever stored or logged by the
  accounting path.

The "no content" guard is structural: a sample is a fixed tuple of
integers (plus a boolean flag and the source label), and the serialized
``recall_stats`` payload never contains any content or query string.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

import pytest

from mnemos.core import recall_accounting
from mnemos.core.recall_accounting import (
    SOURCE_COMPILED,
    SOURCE_COMPRESSED,
    SOURCE_RAW,
    SOURCES,
    count_item_tokens,
    recall_stats,
    record_recall_tokens,
    reset_recall_stats,
)
from mnemos.core.tokens import estimate_tokens


@pytest.fixture(autouse=True)
def _clean_accounting():
    reset_recall_stats()
    yield
    reset_recall_stats()


# ── the accounting module ────────────────────────────────────────────────────


def test_record_and_stats_totals_per_source():
    record_recall_tokens(
        total_tokens=100,
        tokens_raw=60,
        count_raw=2,
        tokens_compiled=30,
        count_compiled=1,
        tokens_compressed=10,
        count_compressed=1,
        truncated=False,
        source="search",
    )
    stats = recall_stats(window_seconds=3600)
    assert stats["calls"] == 1
    assert stats["total_tokens"] == 100
    assert stats["truncated_calls"] == 0
    assert set(stats["sources"].keys()) == set(SOURCES)
    assert stats["sources"][SOURCE_RAW] == {
        "calls": 1,
        "total_tokens": 60,
        "p50_tokens": 60.0,
        "p95_tokens": 60.0,
        "count": 2,
    }
    assert stats["sources"][SOURCE_COMPILED]["total_tokens"] == 30
    assert stats["sources"][SOURCE_COMPRESSED]["total_tokens"] == 10
    assert stats["all_time"]["calls"] == 1
    assert stats["all_time"]["total_tokens"] == 100
    assert stats["all_time"]["tokens_raw"] == 60
    assert stats["all_time"]["tokens_compiled"] == 30
    assert stats["all_time"]["tokens_compressed"] == 10
    assert stats["all_time"]["count_raw"] == 2


def test_percentiles_over_a_window():
    for value in (10, 20, 30, 40, 50, 60, 70, 80, 90, 100):
        record_recall_tokens(total_tokens=value, tokens_raw=value, count_raw=1, source="search")
    stats = recall_stats(window_seconds=3600)
    raw = stats["sources"][SOURCE_RAW]
    # Nearest-rank p50 = 50 (5th of 10), p95 = 100 (10th of 10).
    assert raw["p50_tokens"] == 50.0
    assert raw["p95_tokens"] == 100.0
    assert raw["total_tokens"] == 550


def test_window_excludes_older_samples():
    now = 1_000_000.0
    record_recall_tokens(total_tokens=500, tokens_raw=500, count_raw=1, now=now - 7200, source="search")
    record_recall_tokens(total_tokens=25, tokens_raw=25, count_raw=1, now=now - 60, source="search")
    stats = recall_stats(window_seconds=3600, now=now)
    assert stats["calls"] == 1
    assert stats["total_tokens"] == 25
    assert stats["sources"][SOURCE_RAW]["total_tokens"] == 25
    # All-time totals still include both calls — the window only trims the
    # windowed view.
    assert stats["all_time"]["calls"] == 2
    assert stats["all_time"]["total_tokens"] == 525


def test_truncated_calls_counted():
    record_recall_tokens(total_tokens=50, tokens_raw=50, count_raw=1, truncated=True, source="rehydrate")
    record_recall_tokens(total_tokens=50, tokens_raw=50, count_raw=1, truncated=False, source="rehydrate")
    stats = recall_stats(window_seconds=3600)
    assert stats["truncated_calls"] == 1
    assert stats["all_time"]["truncated_calls"] == 1


def test_unknown_source_is_coerced_to_other():
    """A caller-supplied source cannot mint an unbounded label set."""
    sample = record_recall_tokens(total_tokens=1, tokens_raw=1, count_raw=1, source="query=secret thing")
    assert sample.source == "other"


def test_count_item_tokens_uses_repo_estimator_for_body():
    item = {"content": "mnemos is a memory system", "compressed_content": None, "verbatim_content": None}
    expected_body = estimate_tokens("mnemos is a memory system")
    assert count_item_tokens(item) == expected_body + recall_accounting._ITEM_ENVELOPE_TOKENS
    # An empty body still carries the fixed envelope.
    assert count_item_tokens({}) == recall_accounting._ITEM_ENVELOPE_TOKENS


def test_count_item_tokens_ignores_variants_they_are_their_own_bucket():
    """A variant is attributed to ``compressed``, not folded into ``raw``."""
    plain = {"content": "raw body"}
    with_variant = {"content": "raw body", "compressed_content": "short"}
    assert count_item_tokens(with_variant) == count_item_tokens(plain)


def test_split_item_tokens_is_mutually_exclusive():
    assert recall_accounting.split_item_tokens({"content": "body"}) == (
        SOURCE_RAW,
        count_item_tokens({"content": "body"}),
    )
    assert recall_accounting.split_item_tokens({"content": "body", "compressed_content": "short"}) == (
        SOURCE_COMPRESSED,
        estimate_tokens("short"),
    )
    assert recall_accounting.split_item_tokens({"content": "body", "compiled_content": "record"}) == (
        SOURCE_COMPILED,
        estimate_tokens("record"),
    )


def test_recorded_total_is_derived_from_source_buckets():
    """An explicit total that disagrees with the buckets is not trusted."""
    sample = record_recall_tokens(
        total_tokens=999,
        tokens_raw=60,
        count_raw=1,
        tokens_compiled=30,
        count_compiled=1,
        tokens_compressed=10,
        count_compressed=1,
    )
    assert sample.total_tokens == 100
    assert recall_stats(window_seconds=3600)["total_tokens"] == 100


def test_sample_carries_no_content_or_query():
    """The recorded sample's field set is integers + a flag + source only."""
    sample = record_recall_tokens(
        total_tokens=12,
        tokens_raw=12,
        count_raw=1,
        truncated=False,
        source="search",
    )
    fields = set(sample.__dataclass_fields__.keys())
    assert fields == {
        "recorded_at",
        "total_tokens",
        "tokens_raw",
        "count_raw",
        "tokens_compiled",
        "count_compiled",
        "tokens_compressed",
        "count_compressed",
        "truncated",
        "source",
    }
    for name in ("total_tokens", "tokens_raw", "count_raw", "tokens_compiled", "count_compiled", "tokens_compressed"):
        assert isinstance(getattr(sample, name), int)
    assert isinstance(sample.truncated, bool)


def test_serialized_stats_never_contains_query_or_content(caplog):
    secret_query = "super-secret-query-phrase-9f3a"
    secret_content = "classified memory body 7b1c"
    record_recall_tokens(total_tokens=7, tokens_raw=7, count_raw=1, source="search")
    payload = json.dumps(recall_stats(window_seconds=3600))
    assert secret_query not in payload
    assert secret_content not in payload
    # The recorder logs nothing at all — no content, no query text.
    assert not caplog.records


def test_recording_does_not_log_query_or_content(caplog):
    import logging

    with caplog.at_level(logging.DEBUG):
        record_recall_tokens(total_tokens=3, tokens_raw=3, count_raw=1, source="rehydrate")
    assert caplog.records == []


def test_record_call_never_raises_when_metrics_surface_missing(monkeypatch):
    """A missing/broken metrics surface must not fail a recall call."""
    import mnemos.core.observability as obs

    def _boom(**_kwargs):
        raise RuntimeError("metrics down")

    monkeypatch.setattr(obs, "note_recall_tokens", _boom)
    sample = record_recall_tokens(total_tokens=1, tokens_raw=1, count_raw=1, source="search")
    assert sample.total_tokens == 1
    assert recall_stats(window_seconds=3600)["calls"] == 1


# ── search path accounting ───────────────────────────────────────────────────


class _Item:
    def __init__(self, content, compressed_content=None, compiled_content=None):
        self.content = content
        self.compressed_content = compressed_content
        self.verbatim_content = None
        self.compiled_content = compiled_content
        self.metadata = None


def test_search_token_accounting_records_raw_and_compressed():
    from mnemos.api.routes.memories import _record_search_token_accounting

    item = _Item(content="alpha beta gamma", compressed_content="alpha gamma")
    _record_search_token_accounting([item])
    stats = recall_stats(window_seconds=3600)
    assert stats["calls"] == 1
    # The variant was what got served: the item is attributed to
    # ``compressed`` only — never also to ``raw``.
    raw = stats["sources"][SOURCE_RAW]
    assert raw["count"] == 0
    assert raw["total_tokens"] == 0
    compressed = stats["sources"][SOURCE_COMPRESSED]
    assert compressed["count"] == 1
    assert compressed["total_tokens"] == estimate_tokens("alpha gamma")
    assert stats["sources"][SOURCE_COMPILED]["count"] == 0
    assert stats["truncated_calls"] == 0


def test_search_token_accounting_raw_item_counts_content_and_envelope():
    from mnemos.api.routes.memories import _record_search_token_accounting

    item = _Item(content="alpha beta gamma")
    _record_search_token_accounting([item])
    raw = recall_stats(window_seconds=3600)["sources"][SOURCE_RAW]
    assert raw["count"] == 1
    assert raw["total_tokens"] == count_item_tokens(item)


def test_search_token_accounting_total_equals_sum_of_sources():
    """No token is counted twice: total == raw + compiled + compressed."""
    from mnemos.api.routes.memories import _record_search_token_accounting

    items = [
        _Item(content="a plain raw memory body"),
        _Item(content="raw body with variant", compressed_content="the variant"),
        _Item(content="raw body with compiled", compiled_content="a compiled record summary"),
    ]
    _record_search_token_accounting(items)
    stats = recall_stats(window_seconds=3600)
    assert stats["sources"][SOURCE_RAW]["count"] == 1
    assert stats["sources"][SOURCE_COMPRESSED]["count"] == 1
    assert stats["sources"][SOURCE_COMPILED]["count"] == 1
    summed = sum(stats["sources"][name]["total_tokens"] for name in SOURCES)
    assert stats["total_tokens"] == summed
    # And the total is not inflated by a double-counted variant.
    assert stats["total_tokens"] > stats["sources"][SOURCE_COMPRESSED]["total_tokens"]


def test_search_token_accounting_records_compiled_records():
    from mnemos.api.routes.memories import _record_search_token_accounting

    item = _Item(content="raw body", compiled_content="compiled record summary")
    _record_search_token_accounting([item])
    stats = recall_stats(window_seconds=3600)
    compiled = stats["sources"][SOURCE_COMPILED]
    assert compiled["count"] == 1
    assert compiled["total_tokens"] == estimate_tokens("compiled record summary")
    # A compiled record is not also counted as a raw memory.
    assert stats["sources"][SOURCE_RAW]["count"] == 0
    assert stats["total_tokens"] == compiled["total_tokens"]


def test_search_token_accounting_empty_result_is_a_measured_call():
    from mnemos.api.routes.memories import _record_search_token_accounting

    _record_search_token_accounting([])
    stats = recall_stats(window_seconds=3600)
    assert stats["calls"] == 1
    assert stats["total_tokens"] == 0
    assert stats["sources"][SOURCE_RAW]["count"] == 0


def test_search_path_records_accounting_without_changing_results(monkeypatch):
    """Recording runs after the response is built — results identical.

    The real recall-counter bump runs (the fake backend records the call),
    so this also verifies that the accounting does not get in its way and
    that both the search response and the accounting sample reflect the
    same single hit.
    """
    from mnemos.api.dependencies import UserContext
    from mnemos.api.routes import memories
    from mnemos.domain.models import MemorySearchRequest
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    row = {
        "id": "mem_acct_1",
        "content": "remember the milk",
        "category": "general",
        "subcategory": None,
        "created": datetime(2026, 5, 1, tzinfo=timezone.utc),
        "updated": datetime(2026, 5, 1, tzinfo=timezone.utc),
        "metadata": None,
        "quality_rating": 80,
        "compressed_content": None,
        "verbatim_content": None,
        "owner_id": "alice",
        "group_id": None,
        "namespace": "default",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
    }
    backend.memories.configure_return("fts_search", [row])

    user = UserContext(user_id="alice", group_ids=[], role="user", namespace="default", authenticated=True)
    resp = asyncio.run(memories.search_memories(MemorySearchRequest(query="milk", limit=5), user=user))

    assert resp.count == 1
    assert resp.memories[0].id == "mem_acct_1"
    assert "remember the milk" in resp.memories[0].content
    stats = recall_stats(window_seconds=3600)
    assert stats["calls"] == 1
    assert stats["sources"][SOURCE_RAW]["count"] == 1
    # No compressed/compiled text on the hit: only the raw bucket moves and
    # the call total equals that bucket (no double-counting).
    assert stats["sources"][SOURCE_COMPRESSED]["count"] == 0
    assert stats["sources"][SOURCE_COMPILED]["count"] == 0
    assert stats["total_tokens"] == stats["sources"][SOURCE_RAW]["total_tokens"]
    # The recall-frequency bump still runs through the real path: patching
    # it to a no-op (as the previous version of this test did) would only
    # mask a broken integration.
    assert any(name == "bump_recall_counts" for name, _ in backend.memories.calls)


# ── rehydrate path accounting ────────────────────────────────────────────────


class _RehydrateRow(dict):
    def __getitem__(self, key):
        return super().__getitem__(key)


def test_rehydrate_token_accounting_counts_variant_as_compressed(monkeypatch):
    """Rehydrate attributes tokens to compressed when the variant won."""
    from unittest.mock import MagicMock

    import mnemos.core.lifecycle as lifecycle
    from mnemos.api.dependencies import UserContext
    from mnemos.api.routes import memories
    from mnemos.domain.models import RehydrationRequest

    rows = [
        _RehydrateRow(
            id="m1",
            category="general",
            created=datetime(2026, 5, 1, tzinfo=timezone.utc),
            quality_rating=80,
            raw_content="the long raw body of memory one",
            stored_compressed_content=None,
            verbatim_content=None,
            metadata={},
            compressed_content="short variant",
            variant_used=True,
            rank=0.9,
        ),
        _RehydrateRow(
            id="m2",
            category="general",
            created=datetime(2026, 5, 1, tzinfo=timezone.utc),
            quality_rating=80,
            raw_content="the raw body of memory two",
            stored_compressed_content=None,
            verbatim_content=None,
            metadata={},
            compressed_content=None,
            variant_used=False,
            rank=0.5,
        ),
    ]

    class _Conn:
        async def fetch(self, sql, *args):
            return rows

    class _Ctx:
        async def __aenter__(self):
            return _Conn()

        async def __aexit__(self, *a):
            return False

    pool = MagicMock()
    pool.acquire = lambda: _Ctx()
    monkeypatch.setattr(lifecycle, "_pool", pool)
    monkeypatch.setattr(memories, "require_postgres_pool_or_503", lambda **_: pool)
    monkeypatch.setattr(memories, "_rls_context", lambda conn, user: _Ctx())

    user = UserContext(user_id="alice", group_ids=[], role="user", namespace="default", authenticated=True)
    resp = asyncio.run(memories.rehydrate_memories(RehydrationRequest(query="memory", limit=5), user=user))

    assert resp.memories_included == 2
    assert resp.compression_applied is True
    stats = recall_stats(window_seconds=3600)
    assert stats["calls"] == 1
    assert stats["sources"][SOURCE_COMPRESSED]["count"] == 1
    assert stats["sources"][SOURCE_RAW]["count"] == 1
    assert stats["truncated_calls"] == 0


# ── the admin route ──────────────────────────────────────────────────────────


def _root():
    from mnemos.api.dependencies import UserContext

    return UserContext(
        user_id="root",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


def test_recall_stats_route_shape():
    from mnemos.api.routes.admin import RecallStatsResponse, recall_stats_endpoint

    record_recall_tokens(
        total_tokens=42,
        tokens_raw=30,
        count_raw=2,
        tokens_compiled=8,
        count_compiled=1,
        tokens_compressed=4,
        count_compressed=1,
        truncated=True,
        source="search",
    )
    resp = asyncio.run(recall_stats_endpoint(window_seconds=3600, _=_root()))
    assert isinstance(resp, RecallStatsResponse)
    dump = resp.model_dump()
    assert dump["window_seconds"] == 3600.0
    assert dump["calls"] == 1
    assert dump["total_tokens"] == 42
    assert dump["truncated_calls"] == 1
    assert set(dump["sources"].keys()) == {SOURCE_RAW, SOURCE_COMPILED, SOURCE_COMPRESSED}
    assert dump["sources"][SOURCE_RAW]["p50_tokens"] == 30.0
    assert dump["sources"][SOURCE_RAW]["p95_tokens"] == 30.0
    assert dump["sources"][SOURCE_RAW]["count"] == 2
    assert dump["all_time"]["calls"] == 1


def test_recall_stats_route_defaults_window():
    from mnemos.api.routes.admin import recall_stats_endpoint

    from mnemos.core.recall_accounting import DEFAULT_WINDOW_SECONDS

    resp = asyncio.run(recall_stats_endpoint(window_seconds=None, _=_root()))
    assert resp.window_seconds == float(DEFAULT_WINDOW_SECONDS)


def test_recall_stats_route_is_admin_only():
    """Same root gate as GET /admin/compression/status."""
    from fastapi import HTTPException

    from mnemos.api.dependencies import UserContext, require_root
    from mnemos.api.routes import admin as admin_routes

    non_root = UserContext(user_id="alice", group_ids=[], role="user", namespace="default", authenticated=True)
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(require_root(non_root))
    assert exc_info.value.status_code == 403

    # The handler takes ``require_root`` as its only auth dependency.
    route = next(r for r in admin_routes.router.routes if getattr(r, "path", None) == "/admin/recall-stats")
    assert route.methods == {"GET"}
    dependant = route.dependant
    root_dep = dependant.dependencies[0].call
    assert root_dep is require_root


def test_recall_stats_route_contains_no_content():
    from mnemos.api.routes.admin import recall_stats_endpoint

    record_recall_tokens(total_tokens=10, tokens_raw=10, count_raw=1, source="search")
    resp = asyncio.run(recall_stats_endpoint(window_seconds=3600, _=_root()))
    payload = json.dumps(resp.model_dump())
    assert "content" not in payload
    assert "query" not in payload
