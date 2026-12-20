"""Recall token accounting — measurement only (roadmap 8.1).

Measures what a recall call costs in prompt tokens so operators can decide
whether a recall-efficiency feature (headlines, compiled-first ordering,
cached prefixes) is worth building. This module is purely an observer: it
never changes a recall result, an ordering, or a response field.

## What is recorded

Per recall call (search, rehydrate, compiled-record read) one sample with:

* ``total_tokens`` — estimated tokens of the returned payload, the sum of
  the three source buckets below;
* ``tokens_raw`` / ``count_raw`` — tokens and item count from raw memories;
* ``tokens_compiled`` / ``count_compiled`` — tokens and item count from
  PINAKES compiled records;
* ``tokens_compressed`` / ``count_compressed`` — tokens and item count from
  compressed variants;
* ``truncated`` — whether a token budget cut the result.

The three source buckets are **mutually exclusive** per returned item:
:func:`split_item_tokens` assigns each item to exactly one bucket — the
text that was actually returned — so the buckets sum to ``total_tokens``
and no token is counted twice. A raw item that also carries a compressed
variant is attributed to ``compressed`` (the variant is what was served),
a compiled record to ``compiled``, and everything else to ``raw``.

Tokens come from the repository's deterministic estimator
(:func:`mnemos.core.tokens.estimate_tokens`) — no new dependency.

## What is NOT recorded

No memory content, no query text, no memory id, no namespace. A sample is a
fixed tuple of integers plus a truncated flag; there is nothing in the
recorded shape that can carry text. The bounded in-process ring buffer keeps
the most recent samples inside the window (``_MAX_SAMPLES``), and the
counters are plain integer sums — every aggregate the
``GET /admin/recall-stats`` route serves is derived from these numbers only.

## Where it lives

The store is a process-local, thread-safe bounded ring (``deque`` guarded by
a ``threading.Lock``). That matches the existing observability model —
``mnemos/core/observability.py`` gauges are process-local too — and keeps
the hot path free of database writes. The Prometheus surface
(``mnemos_recall_tokens_total`` and friends in ``mnemos/core/observability.py``)
is emitted from the same recording call when ``prometheus_client`` is
installed.
"""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Iterable

from mnemos.core.tokens import estimate_tokens

#: Source labels a sample can contribute to. Fixed, so the label cardinality
#: of the Prometheus series is bounded and no caller-supplied value can ever
#: become a label.
SOURCE_RAW = "raw"
SOURCE_COMPILED = "compiled"
SOURCE_COMPRESSED = "compressed"
SOURCES: tuple[str, ...] = (SOURCE_RAW, SOURCE_COMPILED, SOURCE_COMPRESSED)

#: How many recent samples the in-process window retains. A sample is a
#: fixed-shape integer tuple (~80 bytes), so 4096 samples is a few hundred
#: kilobytes of process memory and covers p50/p95 over a busy recall window.
_MAX_SAMPLES = 4096

#: Default window for ``GET /admin/recall-stats`` when the caller names none.
DEFAULT_WINDOW_SECONDS = 3600
#: Upper bound the route accepts, so a single request cannot ask the ring to
#: walk an unbounded span.
MAX_WINDOW_SECONDS = 7 * 24 * 3600


@dataclass(frozen=True)
class RecallTokenSample:
    """One recall call's token accounting — integers and a flag, no text."""

    recorded_at: float
    total_tokens: int
    tokens_raw: int
    count_raw: int
    tokens_compiled: int
    count_compiled: int
    tokens_compressed: int
    count_compressed: int
    truncated: bool
    source: str = "search"


_lock = threading.Lock()
_samples: deque[RecallTokenSample] = deque(maxlen=_MAX_SAMPLES)
_totals: dict[str, int] = {
    "calls": 0,
    "total_tokens": 0,
    "tokens_raw": 0,
    "count_raw": 0,
    "tokens_compiled": 0,
    "count_compiled": 0,
    "tokens_compressed": 0,
    "count_compressed": 0,
    "truncated_calls": 0,
}


def count_tokens(text: Any) -> int:
    """Estimate the tokens of one text field using the repo estimator."""
    if not isinstance(text, str) or not text:
        return 0
    return estimate_tokens(text)


def count_item_tokens(item: Any) -> int:
    """Estimate the prompt tokens one returned item costs.

    Each returned item is a record with a text body and small fixed
    envelope fields (category, dates, ids). The body text is counted with
    the repository estimator; the envelope is a small fixed overhead so two
    sources with the same body text compare equal and an empty body still
    counts its envelope. ``item`` may be a mapping or an object with
    attributes (the API's ``MemoryItem`` or a raw row dict).

    Only the item's ``content`` is counted here. The compressed and verbatim
    variants are *separate* source buckets (see :func:`split_item_tokens`):
    an item that carries both a raw body and a compressed variant must be
    attributed to exactly one bucket per token, never to both.
    """
    return count_tokens(_item_field(item, "content")) + _ITEM_ENVELOPE_TOKENS


def count_text_tokens(text: Any) -> int:
    """Estimate the tokens of a standalone text fragment (no item envelope).

    Used for a source bucket whose text is not the item's ``content``
    field: the compressed variant of a rehydrated row, or the compiled
    record an item carries.
    """
    return count_tokens(text)


def split_item_tokens(item: Any) -> tuple[str, int]:
    """Classify one returned item into its single source bucket.

    Returns ``(source, tokens)`` where ``source`` is exactly one of
    :data:`SOURCES` and ``tokens`` is that bucket's contribution for this
    item. The buckets are mutually exclusive by construction — an item is
    attributed to the text that was actually returned, so the per-source
    totals sum to ``total_tokens`` with no token counted twice:

    * a compressed variant *wins* when the item carries one and the raw
      body is absent or the variant is what was served; a returned item
      carries its compressed text alongside ``content`` only when the
      payload was built from the variant, so a non-empty
      ``compressed_content`` is attributed to ``compressed``;
    * a PINAKES compiled record (``compiled_content`` / metadata) is its
      own bucket when no compressed variant was returned;
    * otherwise the item is a raw memory and counts its ``content`` plus
      the fixed item envelope.

    An item may carry more than one text field (the API surfaces the raw
    body and the variant side by side); the attribution order above picks
    the single bucket the item is counted in so the sum across sources is
    the total and nothing is double-counted.
    """
    compressed = _item_field(item, "compressed_content")
    if isinstance(compressed, str) and compressed:
        return SOURCE_COMPRESSED, count_text_tokens(compressed)
    compiled = _compiled_record_text(item)
    if compiled:
        return SOURCE_COMPILED, count_text_tokens(compiled)
    return SOURCE_RAW, count_item_tokens(item)


def _compiled_record_text(item: Any) -> str:
    """The PINAKES compiled-record text an item carries, if any.

    Compiled records are not part of the default memory payload; a caller
    that asked for compiled-first content gets one under ``compiled_content``
    or in ``metadata``. Returns the text, or ``""`` when there is none.
    """
    compiled = _item_field(item, "compiled_content")
    if isinstance(compiled, str) and compiled:
        return compiled
    metadata = _item_field(item, "metadata")
    if isinstance(metadata, dict):
        for key in ("compiled_content", "compiled"):
            value = metadata.get(key)
            if isinstance(value, str) and value:
                return value
    return ""


#: Fixed per-item envelope (category, created, id, separators) counted so a
#: record with an empty body still measures a positive envelope cost. Small
#: and constant — this is an estimator, not a tokenizer.
_ITEM_ENVELOPE_TOKENS = 8


def _item_field(item: Any, key: str) -> Any:
    if isinstance(item, dict):
        return item.get(key)
    getter = getattr(item, "get", None)
    if callable(getter):
        try:
            return getter(key)
        except Exception:
            return None
    return getattr(item, key, None)


def record_recall_tokens(
    *,
    total_tokens: int = 0,
    tokens_raw: int = 0,
    count_raw: int = 0,
    tokens_compiled: int = 0,
    count_compiled: int = 0,
    tokens_compressed: int = 0,
    count_compressed: int = 0,
    truncated: bool = False,
    source: str = "search",
    now: float | None = None,
) -> RecallTokenSample:
    """Record one recall call's token accounting.

    Coerces counts to non-negative ints and ignores unknown ``source``
    values (they are folded to ``"other"`` in the Prometheus label so a
    caller cannot mint an unbounded label set). The recorded sample never
    carries text — only the integers and the truncation flag.

    ``tokens_raw``, ``tokens_compiled`` and ``tokens_compressed`` are
    mutually exclusive buckets (see :func:`split_item_tokens`), so
    ``total_tokens`` is *derived* as their sum rather than trusted from the
    caller: an explicit ``total_tokens`` that disagrees with the buckets
    would double-count a bucket in the aggregate, so the parameter is
    accepted for call-site readability and ignored. ``total_tokens`` always
    equals the sum of ``sources[*].total_tokens``.
    """
    raw_tokens = max(0, int(tokens_raw))
    compiled_tokens = max(0, int(tokens_compiled))
    compressed_tokens = max(0, int(tokens_compressed))
    sample = RecallTokenSample(
        recorded_at=float(now if now is not None else time.time()),
        total_tokens=raw_tokens + compiled_tokens + compressed_tokens,
        tokens_raw=raw_tokens,
        count_raw=max(0, int(count_raw)),
        tokens_compiled=compiled_tokens,
        count_compiled=max(0, int(count_compiled)),
        tokens_compressed=compressed_tokens,
        count_compressed=max(0, int(count_compressed)),
        truncated=bool(truncated),
        source=str(source) if source in {"search", "rehydrate", "compiled_read"} else "other",
    )
    with _lock:
        _samples.append(sample)
        _totals["calls"] += 1
        _totals["total_tokens"] += sample.total_tokens
        _totals["tokens_raw"] += sample.tokens_raw
        _totals["count_raw"] += sample.count_raw
        _totals["tokens_compiled"] += sample.tokens_compiled
        _totals["count_compiled"] += sample.count_compiled
        _totals["tokens_compressed"] += sample.tokens_compressed
        _totals["count_compressed"] += sample.count_compressed
        if sample.truncated:
            _totals["truncated_calls"] += 1

    # Mirror into the Prometheus surface when it is installed (soft-optional;
    # the import is inside the call so a test that swaps observability
    # internals sees the live binding).
    try:
        from mnemos.core.observability import note_recall_tokens

        note_recall_tokens(
            total_tokens=sample.total_tokens,
            tokens_raw=sample.tokens_raw,
            tokens_compiled=sample.tokens_compiled,
            tokens_compressed=sample.tokens_compressed,
            count_raw=sample.count_raw,
            count_compiled=sample.count_compiled,
            count_compressed=sample.count_compressed,
            truncated=sample.truncated,
            source=sample.source,
        )
    except Exception:
        # Metrics are observability, never correctness: a missing/broken
        # metrics surface must not fail a recall call.
        pass
    return sample


def _percentile(sorted_values: list[int], pct: float) -> float | None:
    """Nearest-rank percentile of an ascending list; ``None`` when empty."""
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return float(sorted_values[min(rank - 1, len(sorted_values) - 1)])


def _window_samples(window_seconds: float, now: float | None = None) -> list[RecallTokenSample]:
    cutoff = float(now if now is not None else time.time()) - max(0.0, float(window_seconds))
    with _lock:
        return [s for s in _samples if s.recorded_at >= cutoff]


def _source_stats(values: list[int], counts: list[int]) -> dict[str, Any]:
    ordered = sorted(values)
    return {
        "calls": len(values),
        "total_tokens": int(sum(values)),
        "p50_tokens": _percentile(ordered, 50.0),
        "p95_tokens": _percentile(ordered, 95.0),
        "count": int(sum(counts)),
    }


def recall_stats(
    window_seconds: float = DEFAULT_WINDOW_SECONDS,
    *,
    now: float | None = None,
    samples: Iterable[RecallTokenSample] | None = None,
) -> dict[str, Any]:
    """Totals and p50/p95 per source type over ``window_seconds``.

    The window is walked over the in-process ring; a sample outside the
    window is excluded from every aggregate below. ``samples`` lets a test
    pass an explicit list without touching the process ring.
    """
    window = max(0.0, float(window_seconds))
    effective_now = float(now if now is not None else time.time())
    if samples is None:
        windowed = _window_samples(window, effective_now)
    else:
        cutoff = effective_now - window
        windowed = [s for s in samples if s.recorded_at >= cutoff]

    raw = [s.tokens_raw for s in windowed]
    compiled = [s.tokens_compiled for s in windowed]
    compressed = [s.tokens_compressed for s in windowed]
    totals_sample = [s.total_tokens for s in windowed]

    with _lock:
        all_time = dict(_totals)

    return {
        "window_seconds": window,
        "calls": len(windowed),
        "total_tokens": int(sum(totals_sample)),
        "truncated_calls": sum(1 for s in windowed if s.truncated),
        "sources": {
            SOURCE_RAW: _source_stats(raw, [s.count_raw for s in windowed]),
            SOURCE_COMPILED: _source_stats(compiled, [s.count_compiled for s in windowed]),
            SOURCE_COMPRESSED: _source_stats(compressed, [s.count_compressed for s in windowed]),
        },
        "all_time": {
            "calls": all_time["calls"],
            "total_tokens": all_time["total_tokens"],
            "truncated_calls": all_time["truncated_calls"],
            "tokens_raw": all_time["tokens_raw"],
            "tokens_compiled": all_time["tokens_compiled"],
            "tokens_compressed": all_time["tokens_compressed"],
            "count_raw": all_time["count_raw"],
            "count_compiled": all_time["count_compiled"],
            "count_compressed": all_time["count_compressed"],
        },
    }


def reset_recall_stats() -> None:
    """Clear the process ring and totals. Test helper; no production caller."""
    with _lock:
        _samples.clear()
        for key in _totals:
            _totals[key] = 0
