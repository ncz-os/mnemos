"""Characterisation pins for the federation id/key helpers.

Tests only: ``mnemos/domain/federation/parity.py`` is unchanged.

Import note: ``mnemos/domain/federation/`` has no ``__init__.py`` and
``mnemos/domain/federation.py`` exists beside it. What makes
``mnemos.domain.federation.parity`` importable anyway is ``federation.py``
declaring ``__path__`` for its own ``federation/`` subdirectory -- it is that
namespace framing, not the file loader, that reaches the sibling module. The
helpers are loaded here by file so they can be pinned even if the module's
importing surface changes, but the documented package path is exercised
separately (``test_parity_is_reachable_through_the_documented_package_path``)
so the plan's parenthetical, which called the path unreachable, cannot regress
silently.
"""

from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path

import pytest

PARITY_PATH = Path(__file__).resolve().parents[1] / "mnemos" / "domain" / "federation" / "parity.py"
SPEC = importlib.util.spec_from_file_location("parity_under_test", PARITY_PATH)
assert SPEC is not None and SPEC.loader is not None
parity = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(parity)

_feed_ids = parity._feed_ids
_source_keyset = parity._source_keyset
_bucket = parity._bucket
DEFAULT_SAMPLE = parity.DEFAULT_SAMPLE


class _Tx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False


class FakeFederation:
    """Scripted answers, one list per call, with the kwargs of every call kept."""

    def __init__(self, feed_pages=(), source_pages=()):
        self.feed_pages = [list(page) for page in feed_pages]
        self.source_pages = [list(page) for page in source_pages]
        self.feed_calls: list[dict] = []
        self.source_calls: list[dict] = []

    async def feed_query(self, tx, **kwargs):
        self.feed_calls.append(kwargs)
        return self.feed_pages.pop(0) if self.feed_pages else []

    async def fetch_source_export_keyset_page(self, tx, **kwargs):
        self.source_calls.append(kwargs)
        return self.source_pages.pop(0) if self.source_pages else []


class FakeBackend:
    def __init__(self, federation):
        self.federation = federation

    def transactional(self):
        return _Tx()


def _row(id_, updated="2026-11-06T00:00:00Z", content_hash="h"):
    return {"id": id_, "updated": updated, "content_hash": content_hash}


def _run(coro):
    return asyncio.run(coro)


def test_feed_ids_returns_the_ids_of_one_short_page():
    fed = FakeFederation(feed_pages=[[_row("a"), _row("b")]])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=10)) == {"a", "b"}
    assert len(fed.feed_calls) == 1


def test_feed_ids_of_an_empty_feed_is_the_empty_set():
    fed = FakeFederation()
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=10)) == set()
    assert len(fed.feed_calls) == 1


def test_feed_ids_pages_and_stops_on_a_short_page():
    fed = FakeFederation(feed_pages=[[_row("a"), _row("b")], [_row("c")]])
    result = _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=2))
    assert result == {"a", "b", "c"}
    assert len(fed.feed_calls) == 2
    assert fed.feed_calls[0]["since_id"] is None
    assert fed.feed_calls[1]["since_id"] == "b"
    assert fed.feed_calls[1]["since_updated"] == "2026-11-06T00:00:00Z"


def test_feed_ids_forwards_the_scope_and_never_asks_for_compressed_rows():
    fed = FakeFederation(feed_pages=[[_row("a")]])
    _run(_feed_ids(FakeBackend(fed), namespaces=["ns"], categories=["c"], page_size=5))
    call = fed.feed_calls[0]
    assert call["namespaces"] == ["ns"]
    assert call["categories"] == ["c"]
    assert call["limit"] == 5
    assert call["prefer_compressed"] is False


def test_feed_ids_collapses_duplicates():
    fed = FakeFederation(feed_pages=[[_row("a"), _row("a")]])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=5)) == {"a"}


def test_feed_ids_pays_one_extra_query_after_a_full_page():
    fed = FakeFederation(feed_pages=[[_row("a"), _row("b")]])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=2)) == {"a", "b"}
    assert len(fed.feed_calls) == 2


def test_source_keyset_maps_ids_to_content_hashes():
    fed = FakeFederation(source_pages=[[_row("a", content_hash="h1"), _row("b", content_hash=None)]])
    keys = _run(_source_keyset(FakeBackend(fed), namespaces=["ns"], categories=["c"], page_size=10))
    assert keys == {"a": "h1", "b": None}
    assert fed.source_calls[0]["after_id"] is None
    assert fed.source_calls[0]["limit"] == 10
    assert fed.source_calls[0]["namespaces"] == ["ns"]
    assert fed.source_calls[0]["categories"] == ["c"]


def test_source_keyset_pages_by_the_last_id():
    fed = FakeFederation(source_pages=[[_row("a"), _row("b")], [_row("c")]])
    keys = _run(_source_keyset(FakeBackend(fed), namespaces=[], categories=[], page_size=2))
    assert set(keys) == {"a", "b", "c"}
    assert len(fed.source_calls) == 2
    assert fed.source_calls[1]["after_id"] == "b"


def test_pinned_divergence_source_keyset_pays_one_extra_query_after_a_full_page():
    """Pinned divergence, not endorsed: like ``_feed_ids``, ``_source_keyset``
    only stops on an empty or short page, so a last page that is exactly full
    costs one extra empty query before the loop exits."""
    fed = FakeFederation(source_pages=[[_row("a"), _row("b")]])
    keys = _run(_source_keyset(FakeBackend(fed), namespaces=[], categories=[], page_size=2))
    assert keys == {"a": "h", "b": "h"}
    assert len(fed.source_calls) == 2
    assert fed.source_calls[1]["after_id"] == "b"


def test_source_keyset_of_an_empty_source_is_empty():
    fed = FakeFederation()
    assert _run(_source_keyset(FakeBackend(fed), namespaces=[], categories=[], page_size=10)) == {}


def test_bucket_reports_count_sample_and_truncation():
    ids = [f"id-{n:02d}" for n in range(120)]
    bucket = _bucket(ids, DEFAULT_SAMPLE)
    assert bucket["count"] == 120
    assert bucket["sample"] == sorted(ids)[:DEFAULT_SAMPLE]
    assert bucket["sample_truncated"] is True


def test_bucket_caps_the_sample_at_the_page_size():
    ids = ["b", "a", "c"]
    assert _bucket(ids, 2)["sample"] == ["a", "b"]
    assert _bucket(ids, 2)["sample_truncated"] is True


def test_bucket_caps_a_large_page_size_at_the_default_sample():
    """Pin 4 promises coverage for ``page_size > 50``: the cap is
    ``min(DEFAULT_SAMPLE, page_size)``, so a page_size of 100 on 120 ids
    still samples only the first 50 sorted ids. An implementation using
    ``sample_cap = page_size`` would return 100 ids here instead of 50."""
    ids = [f"id-{n:02d}" for n in range(120)]
    bucket = _bucket(ids, 100)
    assert bucket["count"] == 120
    assert bucket["sample"] == sorted(ids)[:DEFAULT_SAMPLE]
    assert len(bucket["sample"]) == DEFAULT_SAMPLE == 50
    assert bucket["sample_truncated"] is True


def test_bucket_caps_the_sample_at_the_default_sample_boundary():
    """Pin 4 also promises coverage at ``page_size == 50``. At the boundary
    the cap equals ``DEFAULT_SAMPLE``, so on 50 ids nothing is truncated and
    on 51 ids exactly one is dropped. An implementation using
    ``sample_cap = page_size + 1`` (or any drift from ``min``) would fail
    here."""
    ids_50 = [f"id-{n:02d}" for n in range(50)]
    boundary = _bucket(ids_50, DEFAULT_SAMPLE)
    assert boundary == {"count": 50, "sample": sorted(ids_50), "sample_truncated": False}
    ids_51 = ids_50 + ["zz"]
    just_over = _bucket(ids_51, DEFAULT_SAMPLE)
    assert just_over["count"] == 51
    assert just_over["sample"] == sorted(ids_51)[:DEFAULT_SAMPLE]
    assert just_over["sample_truncated"] is True


def test_bucket_of_a_small_population_is_not_truncated():
    assert _bucket(["a"], 10) == {"count": 1, "sample": ["a"], "sample_truncated": False}
    assert _bucket([], 10) == {"count": 0, "sample": [], "sample_truncated": False}


def test_bucket_samples_nothing_at_a_zero_page_size():
    assert _bucket(["a", "b"], 0) == {"count": 2, "sample": [], "sample_truncated": True}


def test_bucket_never_mutates_the_input():
    ids = ["b", "a"]
    _bucket(ids, 2)
    assert ids == ["b", "a"]


def test_parity_is_reachable_through_the_documented_package_path():
    """The plan's parenthetical called ``mnemos.domain.federation.parity``
    unreachable, blaming shadowing by the sibling ``federation.py`` module.
    That is false: ``federation.py`` publishes ``__path__`` for its own
    ``federation/`` subdirectory, so the submodule resolves. Pin the reachable
    path and keep the "no ``__init__.py``" fact, since that is *why* the
    ``__path__`` declaration is load-bearing."""
    import mnemos.domain.federation.parity as reached

    assert Path(reached.__file__).resolve() == PARITY_PATH
    domain = PARITY_PATH.parents[1]
    assert (domain / "federation.py").is_file()
    assert not (PARITY_PATH.parent / "__init__.py").exists()


def test_pinned_divergence_feed_ids_is_the_live_feed_only_and_has_no_caller():
    """Pinned divergence from the plan: this helper reads the node's own feed
    (``feed_query``), never the source/replica keysets. The plan placed the
    set arithmetic "in the report builder"; in fact ``parity.py`` performs it
    inline in the population builder from ``source_pullable_ids``, and
    ``_feed_ids`` itself has no caller in the package -- only these pins."""
    fed = FakeFederation(feed_pages=[[_row("only-feed-id")]], source_pages=[[_row("only-source-id")]])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=5)) == {"only-feed-id"}
    assert fed.source_calls == []
    callers = [
        path
        for path in PARITY_PATH.parents[2].rglob("*.py")
        if path != PARITY_PATH and "_feed_ids(" in path.read_text() and not path.name.startswith("test_")
    ]
    assert callers == [], f"_feed_ids gained a caller; the plan's claim is now stale: {callers}"


def test_pinned_divergence_the_loop_trusts_the_servers_sequence_not_its_cursor():
    """Pinned divergence, not endorsed -- corrected in round 2.

    The round-1 pin described this as "the loop trusts the SERVER for
    progress". The source says the opposite: ``_feed_ids`` builds its own
    cursor from the rows it just read (``after_id``/``after_updated`` are
    re-derived from the last row, never from anything the backend returns
    out of band), and the server-side ``feed_query`` seeks a monotonic
    journal sequence (``WHERE seq > ? ORDER BY seq``) rather than paging a
    user-visible ordering. The loop therefore cannot notice a server that
    fails to advance: the same page is re-requested until the fake stops
    answering, and the repeat is collapsed by the set, not detected.
    """
    page = [_row("a")]
    fed = FakeFederation(feed_pages=[page, page, page, []])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=1)) == {"a"}
    assert len(fed.feed_calls) == 4
    # Each repeat re-derives the same cursor from the row; there is no
    # independent progress token to compare against.
    assert [call["since_id"] for call in fed.feed_calls] == [None, "a", "a", "a"]
    assert all(call["since_updated"] == "2026-11-06T00:00:00Z" for call in fed.feed_calls[1:])


def test_feeds_rows_wrapper_is_accepted_because_it_subclasses_list():
    """Interface risk, pinned: the backend returns a ``FeedRows`` wrapper, and
    ``_feed_ids`` only works against it because that wrapper subclasses ``list``.

    ``mnemos.persistence.federation_journal.feed_query`` returns
    ``FeedRows(rows, checkpoint=..., pending=...)``, which is
    "list-compatible" by inheritance, not by protocol. ``_feed_ids`` iterates
    its result positionally and calls ``len(rows)``; a refactor of
    ``FeedRows`` to a plain dataclass/tuple (or any Sequence that does not
    subclass ``list``) would not fail loudly at the seam -- it would change
    what the loop pages over. Pin the inheritance explicitly so that
    refactor has to update this helper too.
    """
    from mnemos.persistence.federation_journal import FeedRows

    assert issubclass(FeedRows, list), "FeedRows must stay list-compatible for _feed_ids"
    wrapper = FeedRows([_row("real-id")], checkpoint=7, pending=False)
    fed = FakeFederation(feed_pages=[wrapper])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=1)) == {"real-id"}


def test_feed_ids_against_a_non_list_sequence_degrades_silently():
    """Pinned divergence, not endorsed: the loop's stop test is ``len(rows) <
    page_size``, so it depends on the page being ``list``-shaped.

    A backend that wraps its rows in anything not ``list``-compatible (here a
    plain dataclass with the same three fields -- the shape ``FeedRows``
    would have if it stopped inheriting ``list``) makes ``len()`` raise
    ``TypeError`` instead of the loop refusing the page.
    """
    from dataclasses import dataclass

    @dataclass
    class StrictFeedPage:
        rows: list
        checkpoint: int
        pending: bool

    class StrictFederation:
        async def feed_query(self, tx, **kwargs):
            return StrictFeedPage([_row("real-id")], 1, False)

    with pytest.raises(TypeError):
        _run(_feed_ids(FakeBackend(StrictFederation()), namespaces=[], categories=[], page_size=1))


def test_page_size_zero_never_reaches_the_helpers_through_a_caller():
    """Correction to the round-1 pins, pinned here.

    ``_bucket``'s page_size=0/negative behaviour is real in isolation but
    unreachable through the package: ``replica_parity`` clamps
    ``page_size = max(1, min(int(page_size), 5000))`` before either helper is
    called, and ``reconcile_peer`` takes its page_size from the report it
    re-reads. Pin the clamp so the isolation pins above cannot be read as a
    live defect, and so removing the clamp is a deliberate change.
    """
    import inspect

    src = inspect.getsource(parity.replica_parity)
    assert "max(1, min(int(page_size), 5000))" in src

    # And _feed_ids with page_size <= 0 cannot even terminate on a backend
    # that honors limit: every non-empty page counts as "full" (> 0 rows),
    # so only an empty page stops it.
    fed = FakeFederation(feed_pages=[[_row("a")]])
    assert _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=0)) == {"a"}
    assert len(fed.feed_calls) == 2


def test_pinned_divergence_a_row_without_an_id_raises():
    """Pinned divergence, not endorsed: rows are read by subscript, not skipped."""
    fed = FakeFederation(feed_pages=[[{"updated": "x"}]])
    with pytest.raises(KeyError):
        _run(_feed_ids(FakeBackend(fed), namespaces=[], categories=[], page_size=5))


def test_pinned_divergence_the_bucket_samples_a_list_so_duplicates_repeat():
    assert _bucket(["a", "a"], 10) == {"count": 2, "sample": ["a", "a"], "sample_truncated": False}


def test_pinned_divergence_the_sample_order_is_lexicographic():
    assert _bucket(["9", "10"], 10)["sample"] == ["10", "9"]
