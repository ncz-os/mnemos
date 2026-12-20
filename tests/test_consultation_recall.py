"""Portable tests for consultation recall classification and paging."""

import json

from mnemos.domain.consultation_recall import (
    paginate_full_parts,
    select_full_parts,
)


def test_select_all_preserves_section_and_muse_order():
    full = {
        "source": {"prompt": "Question"},
        "quorum": {"consensus_score": 0.8},
        "synthesis": {"text": "Answer"},
        "muses": [{"provider": "one"}, {"provider": "two"}],
    }

    assert select_full_parts(full, "all") == [
        {"type": "source", "prompt": "Question"},
        {"type": "quorum", "consensus_score": 0.8},
        {"type": "synthesis", "text": "Answer"},
        {"type": "muse:1/2", "provider": "one"},
        {"type": "muse:2/2", "provider": "two"},
    ]


def test_select_single_section_and_empty_muses():
    full = {"source": {"prompt": "Question"}, "muses": []}

    assert select_full_parts(full, "source") == [{"type": "source", "prompt": "Question"}]
    assert select_full_parts(full, "muses") == []
    assert select_full_parts(full, "unknown") == []


def test_paginate_keeps_small_parts_whole_and_reports_total():
    parts = [{"type": "source", "prompt": "Hi"}, {"type": "quorum"}]

    assert paginate_full_parts(parts, 100, 2) == ([parts[1]], 2)


def test_paginate_splits_oversized_unicode_part_into_numbered_chunks():
    part = {"type": "source", "prompt": "café"}
    page_size = 9
    rendered = json.dumps(part, ensure_ascii=False, default=str)
    chunks = [rendered[i : i + page_size] for i in range(0, len(rendered), page_size)]

    pages = [paginate_full_parts([part], page_size, page) for page in range(1, len(chunks) + 1)]

    assert [total for _, total in pages] == [len(chunks)] * len(chunks)
    assert [items[0]["type"] for items, _ in pages] == [
        f"source#{index}/{len(chunks)}" for index in range(1, len(chunks) + 1)
    ]
    assert [items[0]["text"] for items, _ in pages] == chunks
    assert "".join(items[0]["text"] for items, _ in pages) == rendered


def test_paginate_out_of_range_and_empty_return_no_parts():
    parts = [{"type": "source", "prompt": "Hi"}]

    assert paginate_full_parts(parts, 100, 0) == ([], 1)
    assert paginate_full_parts(parts, 100, 2) == ([], 1)
    assert paginate_full_parts([], 100, 1) == ([], 0)
