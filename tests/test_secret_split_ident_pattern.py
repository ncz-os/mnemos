"""The split-fragment identifier pattern matches what it always did, in linear time."""

from __future__ import annotations

import itertools
import re
import time

import pytest

from mnemos.core import secret_detection as sd

# The nested-quantifier form this pattern replaced. It backtracked
# exponentially on a long letter run that ends in a character outside the
# pattern, so it is used here only on short strings.
_OLD = re.compile(r"\A(?:[A-Z]?[a-z]{3,}|[A-Z]{2,})+[0-9]{0,4}\Z")


def _agree(text: str) -> bool:
    return bool(_OLD.match(text)) == bool(sd._SPLIT_IDENT_RE.match(text))


def test_the_pattern_agrees_with_the_old_form_on_every_short_string():
    for length in range(0, 8):
        for chars in itertools.product("aAb1_", repeat=length):
            text = "".join(chars)
            assert _agree(text), text


def test_the_pattern_agrees_with_the_old_form_on_joined_words():
    words = ["abc", "Abcd", "ABC", "AB", "A", "abcdef", "Xyz", "QRST", "a", "ab", "ABc", "aBC", "abCDe"]
    for count in range(1, 5):
        for parts in itertools.product(words, repeat=count):
            for tail in ("", "1", "12345", "_", "1a", "-"):
                text = "".join(parts) + tail
                assert _agree(text), text


@pytest.mark.parametrize(
    "text",
    [
        "a" * 60 + "_",
        "Abcdefghi" * 14 + "_",
        "A" * 80 + "-x",
        "ab" * 40 + "_",
        ("x" * 33 + "-") * 4,
        "aaa" * 40 + "9" * 5,
    ],
)
def test_a_long_letter_run_that_fails_to_match_is_decided_quickly(text):
    start = time.perf_counter()
    assert sd._SPLIT_IDENT_RE.match(text) is None
    assert time.perf_counter() - start < 0.1


def test_redaction_of_many_long_lowercase_words_is_linear():
    text = ("x" * 40 + "api_" + "key ") * 200
    start = time.perf_counter()
    sd.redact_content(text)
    assert time.perf_counter() - start < 2.0
