"""Unit tests for the Accept-header negotiator.

Covers RFC-7231 cases plus MNEMOS-specific defaults:

  * Missing / blank Accept → default JSON.
  * Explicit ``application/json`` or ``*/*`` → default JSON.
  * Recognised non-default types (``text/plain``,
    ``application/x-apollo-dense``) at q=1 win over default.
  * Highest-q wins when multiple types are listed.
  * q=0 explicit refusal is honoured.
  * Malformed q-values fall back to 1.0 (lenient).
  * Unknown media types fall back to default JSON.
"""

from __future__ import annotations

import pytest

import mnemos.api.content_negotiation as cn
from mnemos.api.content_negotiation import negotiate_narrate_format


@pytest.mark.parametrize(
    "accept,expected",
    [
        ("", None),
        ("application/json", None),
        ("*/*", None),
        ("application/*", None),
        ("text/plain", "prose"),
        ("application/x-apollo-dense", "dense"),
        ("Text/Plain", "prose"),  # case-insensitive
        ("APPLICATION/X-APOLLO-DENSE", "dense"),
    ],
)
def test_basic_negotiation(accept, expected):
    assert negotiate_narrate_format(accept) == expected


def test_text_plain_beats_lower_q_json():
    """A higher-q text/plain wins over a lower-q application/json."""
    accept = "application/json;q=0.5, text/plain;q=0.9"
    assert negotiate_narrate_format(accept) == "prose"


def test_json_beats_lower_q_text_plain():
    accept = "text/plain;q=0.5, application/json;q=0.9"
    assert negotiate_narrate_format(accept) is None


def test_dense_beats_lower_q_json():
    accept = "application/json;q=0.4, application/x-apollo-dense;q=0.8"
    assert negotiate_narrate_format(accept) == "dense"


def test_highest_q_wins_regardless_of_position():
    """Ordering in the header must not matter when q values differ."""
    assert negotiate_narrate_format("text/plain;q=0.2, application/x-apollo-dense;q=0.7") == "dense"
    assert negotiate_narrate_format("application/x-apollo-dense;q=0.7, text/plain;q=0.2") == "dense"
    assert negotiate_narrate_format("text/plain;q=0.7, application/x-apollo-dense;q=0.2") == "prose"


def test_dense_vs_prose_tie_goes_to_first_listed():
    """Equal q between two recognised types: stable order wins."""
    assert negotiate_narrate_format("text/plain, application/x-apollo-dense") == "prose"
    assert negotiate_narrate_format("application/x-apollo-dense, text/plain") == "dense"


def test_dense_at_q_zero_is_refused():
    """An explicit q=0 means 'never give me this representation'."""
    accept = "application/x-apollo-dense;q=0, application/json"
    assert negotiate_narrate_format(accept) is None


def test_text_plain_at_q_zero_is_refused():
    accept = "text/plain;q=0, application/json"
    assert negotiate_narrate_format(accept) is None


def test_q_zero_falls_through_to_next_acceptable():
    """A refused first choice must not poison a later acceptable one."""
    assert negotiate_narrate_format("text/plain;q=0, application/x-apollo-dense") == "dense"
    assert negotiate_narrate_format("application/x-apollo-dense;q=0, text/plain") == "prose"


def test_all_types_refused_falls_back_to_json():
    """Error path: the caller refuses everything we know — still JSON, never 406."""
    assert negotiate_narrate_format("text/plain;q=0, application/x-apollo-dense;q=0") is None
    assert negotiate_narrate_format("text/plain;q=0, */*;q=0") is None


def test_garbage_only_header_falls_back_to_json():
    """Error path: nothing parseable at all — default JSON, no exception."""
    assert negotiate_narrate_format(";;;") is None
    assert negotiate_narrate_format(", , ,") is None


def test_first_specified_wins_on_q_tie():
    """When q values are equal, the order in the header determines
    the choice — recognised non-default types listed first should win
    against equally weighted ``*/*``.
    """
    accept = "text/plain, */*"
    assert negotiate_narrate_format(accept) == "prose"

    # Reversed — */* listed first ties with text/plain at q=1, but
    # */* is the default-JSON marker so we prefer JSON when it's
    # listed first.
    accept = "*/*, text/plain"
    assert negotiate_narrate_format(accept) is None


def test_malformed_q_value_falls_back_to_one():
    """If a q-value is unparseable we lean toward acceptable."""
    accept = "text/plain;q=banana"
    assert negotiate_narrate_format(accept) == "prose"


def test_empty_q_value_falls_back_to_one():
    accept = "text/plain;q="
    assert negotiate_narrate_format(accept) == "prose"


def test_unknown_types_fall_back_to_default():
    """Types we don't recognise behave like default JSON."""
    accept = "application/xml, image/png"
    assert negotiate_narrate_format(accept) is None


def test_unknown_with_q_still_falls_back():
    accept = "application/xml;q=0.9, image/png;q=0.8"
    assert negotiate_narrate_format(accept) is None


def test_extension_params_ignored():
    accept = "text/plain;charset=utf-8"
    assert negotiate_narrate_format(accept) == "prose"


def test_whitespace_and_case_normalised():
    assert negotiate_narrate_format("  Text/Plain  ;  q=0.9 , Application/JSON ;q=0.1 ") == "prose"
    assert negotiate_narrate_format("TEXT/PLAIN ; Q=0.9") == "prose"


def test_q_clamping_above_one_treated_as_one():
    """RFC violation but lean toward acceptable rather than reject."""
    accept = "text/plain;q=2.5, application/json"
    assert negotiate_narrate_format(accept) == "prose"


def test_q_clamping_negative_treated_as_zero():
    accept = "text/plain;q=-0.5, application/json"
    assert negotiate_narrate_format(accept) is None


def test_blank_segments_skipped():
    accept = ", , text/plain ,"
    assert negotiate_narrate_format(accept) == "prose"


def test_dispatch_goes_through_recognised_table(monkeypatch):
    """Fake the mapping: routing must follow the table, not hard code."""
    monkeypatch.setattr(cn, "_RECOGNISED", {"application/json": "prose"})
    assert negotiate_narrate_format("application/json") == "prose"
    assert negotiate_narrate_format("text/plain") is None


def test_dispatch_goes_through_json_default_table(monkeypatch):
    """Fake the default set: removing the marker changes the outcome."""
    monkeypatch.setattr(cn, "_JSON_DEFAULT", frozenset())
    assert negotiate_narrate_format("application/json") is None
    assert negotiate_narrate_format("*/*") is None


def test_accept_cases_from_file(tmp_path):
    """Hermetic file-driven check: header/expected pairs on disk."""
    cases = tmp_path / "accept_cases.txt"
    cases.write_text(
        "text/plain=prose\n"
        "application/x-apollo-dense=dense\n"
        "application/json=json\n"
        "*/*=json\n"
        "text/plain;q=0, application/json=json\n",
        encoding="utf-8",
    )
    for line in cases.read_text(encoding="utf-8").splitlines():
        accept, expected = line.rsplit("=", 1)
        want = None if expected == "json" else expected
        assert negotiate_narrate_format(accept) == want, accept
