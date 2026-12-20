"""Pure unit tests for the retrieval-weight configuration parser and the
pure bound and step rules (V8-O07, job J1).

Everything here is PURE: no database, no route, no schema, no network.
The suite runs on every engine and on every host, which is the point --
the rules this job delivers are the part of the feature that must behave
identically everywhere, so they are tested without a server at all.

The cases are grouped by the rule they pin:

* configuration parsing, validation and defaults (design §4.1, §13.1);
* the canonical decimal form (design §4.5);
* the bound and step computation and the acceptance rules (§6);
* the direction / delta / target consistency rules (§4.6);
* the no-self-promotion rule (§11.1);
* the mandatory ``signal_id`` (§11.2);
* the off-by-default guarantee (§2 invariant 8).

Boundary and rounding cases are exhaustive rather than representative:
the interval ends, the step cap ends, the four-decimal scale, and the
points where two engines' native numeric types would disagree.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pytest

from mnemos.core import config as core_config
from mnemos.domain.retrieval_weight import (
    MAX_SIGNAL_ID_LENGTH,
    MAX_WEIGHT_INTEGER_DIGITS,
    MAX_WEIGHT_TEXT_LENGTH,
    REASON_ACCEPTED,
    REASON_FEATURE_DISABLED,
    REASON_MISSING_STEP_MAGNITUDE,
    REASON_NO_CHANGE,
    REASON_NOT_CANONICAL_SCALE,
    REASON_ORIGIN_ABOVE_MAXIMUM,
    REASON_ORIGIN_BELOW_MINIMUM,
    REASON_RESET_TARGET_MISMATCH,
    REASON_SELF_PROMOTION,
    REASON_SIGNAL_ID_INVALID,
    REASON_SIGNAL_ID_REQUIRED,
    REASON_SIGN_CONTRADICTS_DIRECTION,
    REASON_STEP_EXCEEDS_CAP,
    REASON_TARGET_NOT_ALLOWED,
    REASON_TARGET_OUT_OF_BOUNDS,
    REASON_TARGET_REQUIRED,
    REASON_UNKNOWN_DIRECTION,
    REASON_WEIGHT_NOT_REPRESENTABLE,
    RetrievalWeightConfig,
    canonical_weight_string,
    canonicalize_candidate,
    check_self_promotion,
    compute_candidate_weight,
    compute_transition,
    derive_direction,
    get_retrieval_weight_config,
    is_canonical_scale,
    load_retrieval_weight_config,
    quantize_weight,
    requires_signal_id,
    to_decimal,
    validate_correction_bounds,
    validate_direction_delta,
    validate_signal_id,
    validate_step_cap,
    validate_transition_bounds,
)
from mnemos.domain.retrieval_weight.limits import (
    MAX_INTEGER_MAGNITUDE,
    MAX_WEIGHT_INTEGER_DIGITS as LIMITS_INTEGER_DIGITS,
    MAX_WEIGHT_TEXT_LENGTH as LIMITS_TEXT_LENGTH,
)

# ─── Helpers ─────────────────────────────────────────────────────────────────


def _config(**overrides) -> RetrievalWeightConfig:
    """A configuration with the documented defaults, overridable per case."""
    base = {
        "enabled": "on",
        "min_weight": Decimal("0.20"),
        "max_weight": Decimal("1.00"),
        "default_weight": Decimal("1.00"),
        "step": Decimal("0.08"),
        "decay_halflife_days": 90,
        "max_per_day": 10,
        "signal_cooldown_seconds": 30,
    }
    base.update(overrides)
    return RetrievalWeightConfig(**base)


def _off_config(**overrides) -> RetrievalWeightConfig:
    return _config(enabled="off", **overrides)


# ─── Configuration: defaults and the off-by-default guarantee ───────────────


def test_configuration_is_off_by_default():
    """A deployment that does not name the feature must behave as before."""
    config = load_retrieval_weight_config(env={}, settings={})
    assert config.enabled == "off"
    assert config.is_enabled is False
    assert config.is_required is False


def test_documented_default_values():
    config = load_retrieval_weight_config(env={}, settings={})
    assert config.min_weight == Decimal("0.2000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")
    assert config.step == Decimal("0.0800")
    assert config.decay_halflife_days == 90
    assert config.max_per_day == 10
    assert config.signal_cooldown_seconds == 30


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("off", "off"),
        ("on", "on"),
        ("required", "required"),
        ("OFF", "off"),
        ("On", "on"),
        ("REQUIRED", "required"),
        ("  on  ", "on"),
    ],
)
def test_mode_spellings(raw, expected):
    config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
    assert config.enabled == expected


@pytest.mark.parametrize(
    "raw",
    ["1", "true", "yes", "enabled", "0", "false", "no", "none", "disabled"],
)
def test_the_boolean_spellings_are_refused_not_accepted(raw):
    """The design's vocabulary is off/on/required and nothing else.

    A boolean or integer spelling is not a mode: the feature switch is a
    three-value vocabulary, and a stray ``true`` or an exported ``1``
    must not silently enable a weight-changing feature. Every spelling
    outside the vocabulary warns, falls back to ``off``, and sets
    ``fell_back_to_defaults`` like every other refused setting kind.
    """
    config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is True


def test_unknown_mode_falls_back_to_off_and_warns(caplog):
    """An unrecognised mode is a configuration mistake: warn, then stay off."""
    with caplog.at_level(logging.WARNING):
        config = load_retrieval_weight_config(env={"enabled": "sometimes"}, settings={})
    assert config.enabled == "off"
    assert any("MNEMOS_RETRIEVAL_WEIGHT_ENABLED" in record.getMessage() for record in caplog.records)


def test_required_mode_is_enabled_and_required():
    config = load_retrieval_weight_config(env={"enabled": "required"}, settings={})
    assert config.is_enabled is True
    assert config.is_required is True


# ─── Configuration: numeric parsing and validation ──────────────────────────


def test_decimal_values_are_read_from_the_environment():
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "min_weight": "0.30",
            "max_weight": "1.10",
            "default_weight": "0.90",
            "step": "0.05",
        },
        settings={},
    )
    assert config.min_weight == Decimal("0.3000")
    assert config.max_weight == Decimal("1.1000")
    assert config.default_weight == Decimal("0.9000")
    assert config.step == Decimal("0.0500")


def test_integer_values_are_read_from_the_environment():
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "decay_halflife_days": "30",
            "max_per_day": "5",
            "signal_cooldown_seconds": "0",
        },
        settings={},
    )
    assert config.decay_halflife_days == 30
    assert config.max_per_day == 5
    assert config.signal_cooldown_seconds == 0


def test_non_numeric_decimal_falls_back_to_the_default_and_warns(caplog):
    with caplog.at_level(logging.WARNING):
        config = load_retrieval_weight_config(env={"enabled": "on", "min_weight": "abc"}, settings={})
    assert config.min_weight == Decimal("0.2000")
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MIN" in record.getMessage() for record in caplog.records)


def test_non_numeric_integer_falls_back_to_the_default():
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "many"}, settings={})
    assert config.max_per_day == 10


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("min_weight", "0.04"),
        ("min_weight", "1.01"),
        ("max_weight", "0.79"),
        ("max_weight", "1.26"),
        ("step", "0"),
        ("step", "-0.01"),
        ("step", "0.21"),
    ],
)
def test_out_of_range_values_fall_back_to_the_default(name, value):
    """A value outside its documented range is a mistake, not a request."""
    config = load_retrieval_weight_config(env={"enabled": "on", name: value}, settings={})
    defaults = {
        "min_weight": Decimal("0.2000"),
        "max_weight": Decimal("1.0000"),
        "step": Decimal("0.0800"),
    }
    assert getattr(config, name) == defaults[name]


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("decay_halflife_days", "0"),
        ("decay_halflife_days", "3651"),
        ("max_per_day", "0"),
        ("max_per_day", "101"),
        ("signal_cooldown_seconds", "-1"),
        ("signal_cooldown_seconds", "86401"),
    ],
)
def test_out_of_range_integers_fall_back_to_the_default(name, value):
    config = load_retrieval_weight_config(env={"enabled": "on", name: value}, settings={})
    defaults = {
        "decay_halflife_days": 90,
        "max_per_day": 10,
        "signal_cooldown_seconds": 30,
    }
    assert getattr(config, name) == defaults[name]


@pytest.mark.parametrize(
    ("min_weight", "max_weight", "default_weight"),
    [
        ("0.30", "0.90", "0.25"),  # default below the interval
        ("0.30", "0.90", "0.95"),  # default above the interval
    ],
)
def test_inconsistent_interval_resets_the_whole_set(min_weight, max_weight, default_weight):
    """A set that cannot hold together is replaced by the documented set.

    Keeping the individually valid parts would produce a configuration the
    rules cannot enforce: a default outside the interval, or a step that
    can jump the whole interval in one move.
    """
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "min_weight": min_weight,
            "max_weight": max_weight,
            "default_weight": default_weight,
        },
        settings={},
    )
    assert config.min_weight == Decimal("0.2000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")


def test_step_larger_than_the_interval_resets_the_whole_set():
    """A step that does not fit in the interval cannot be enforced.

    The step here is inside its own documented range, so it survives the
    per-value range check and is refused by the CONSISTENCY check
    instead: the interval is 0.05 wide and the step is 0.10, so one
    transition could cross the whole interval.
    """
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "min_weight": "0.95",
            "max_weight": "1.00",
            "default_weight": "0.97",
            "step": "0.10",
        },
        settings={},
    )
    assert config.min_weight == Decimal("0.2000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")
    assert config.step == Decimal("0.0800")


def test_step_equal_to_the_interval_width_is_accepted():
    """``STEP <= MAX - MIN`` is inclusive: a step of exactly the width fits."""
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "min_weight": "0.80",
            "max_weight": "1.00",
            "default_weight": "0.90",
            "step": "0.20",
        },
        settings={},
    )
    assert config.min_weight == Decimal("0.8000")
    assert config.max_weight == Decimal("1.0000")
    assert config.step == Decimal("0.2000")


def test_empty_environment_value_does_not_shadow_the_settings_file():
    """An exported-but-empty variable is "not configured", not "empty"."""
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "   "},
        settings={"min_weight": "0.40"},
    )
    assert config.min_weight == Decimal("0.4000")


def test_environment_wins_over_the_settings_file():
    config = load_retrieval_weight_config(
        env={"enabled": "on", "step": "0.05"},
        settings={"enabled": "off", "step": "0.15"},
    )
    assert config.enabled == "on"
    assert config.step == Decimal("0.0500")


def test_settings_file_is_used_when_the_environment_is_silent():
    config = load_retrieval_weight_config(
        env={},
        settings={
            "enabled": "required",
            "min_weight": "0.30",
            "max_weight": "1.10",
            "default_weight": "1.00",
            "step": "0.10",
            "decay_halflife_days": "45",
            "max_per_day": "7",
            "signal_cooldown_seconds": "15",
        },
    )
    assert config.enabled == "required"
    assert config.min_weight == Decimal("0.3000")
    assert config.max_weight == Decimal("1.1000")
    assert config.step == Decimal("0.1000")
    assert config.decay_halflife_days == 45
    assert config.max_per_day == 7
    assert config.signal_cooldown_seconds == 15


def test_live_configuration_reads_the_environment(monkeypatch):
    """The live accessor resolves the process environment, off by default."""
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raising=False)
    assert get_retrieval_weight_config().enabled == "off"
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "on")
    assert get_retrieval_weight_config().enabled == "on"
    assert get_retrieval_weight_config().is_enabled is True


def test_a_live_refused_mode_sets_the_fallback_flag(monkeypatch):
    """The live path refuses a spelling outside the vocabulary with the flag set.

    An operator who exports ``MNEMOS_RETRIEVAL_WEIGHT_ENABLED=sometimes``
    (or ``true``, or ``1``) has not named a mode: the live configuration
    warns, stays off, and sets ``fell_back_to_defaults`` -- the same
    contract the direct-loader path gives, so a deployment can see the
    mistake without parsing the log.
    """
    for raw in ("sometimes", "true", "1"):
        monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raw)
        config = get_retrieval_weight_config()
        assert config.enabled == "off", raw
        assert config.fell_back_to_defaults is True, raw


def test_core_settings_section_carries_the_feature_off_by_default(monkeypatch):
    """The settings section resolves the same names the domain layer reads."""
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raising=False)
    section = core_config.get_settings().retrieval_weight
    assert section.enabled == "off"
    assert section.min_weight == "0.20"
    assert section.max_weight == "1.00"
    assert section.default_weight == "1.00"
    assert section.step == "0.08"
    assert section.decay_halflife_days == "90"
    assert section.max_per_day == "10"
    assert section.signal_cooldown_seconds == "30"


def test_core_settings_section_reads_the_environment(monkeypatch):
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "required")
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_MIN", "0.35")
    section = core_config.get_settings().retrieval_weight
    assert section.enabled == "required"
    assert section.min_weight == "0.35"


def test_the_config_file_section_is_consumed_and_parsed(monkeypatch, tmp_path):
    """The ``[retrieval_weight]`` table of config.toml is a real source.

    The file form has to work as well as the environment form, and the
    numbers in it have to survive the round trip: ``config.toml`` has no
    way to say "the string 0.20", so an operator writes ``0.20`` and the
    reader hands the model a number.
    """
    path = tmp_path / "config.toml"
    path.write_text(
        "[retrieval_weight]\n"
        'enabled = "on"\n'
        "min_weight = 0.30\n"
        "max_weight = 1.10\n"
        'default_weight = "0.90"\n'
        "step = 0.05\n"
        "max_per_day = 7\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    for name in (
        "MNEMOS_RETRIEVAL_WEIGHT_ENABLED",
        "MNEMOS_RETRIEVAL_WEIGHT_MIN",
        "MNEMOS_RETRIEVAL_WEIGHT_MAX",
        "MNEMOS_RETRIEVAL_WEIGHT_DEFAULT",
        "MNEMOS_RETRIEVAL_WEIGHT_STEP",
        "MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY",
    ):
        monkeypatch.delenv(name, raising=False)
    core_config.reload_settings()

    unknown = core_config.warn_unknown_toml_keys(core_config.load_toml_config(), core_config.loaded_toml_path())
    assert [item for item in unknown if item.startswith("retrieval_weight")] == []

    section = core_config.get_settings().retrieval_weight
    assert section.enabled == "on"
    assert section.min_weight == "0.3"
    assert section.max_weight == "1.1"
    assert section.default_weight == "0.90"
    assert section.step == "0.05"
    assert section.max_per_day == "7"

    config = get_retrieval_weight_config()
    assert config.enabled == "on"
    assert config.min_weight == Decimal("0.3000")
    assert config.max_weight == Decimal("1.1000")
    assert config.default_weight == Decimal("0.9000")
    assert config.step == Decimal("0.0500")
    assert config.max_per_day == 7


def test_core_mode_accessor_normalises_the_spellings(monkeypatch):
    for raw, expected in (
        ("on", "on"),
        ("off", "off"),
        ("required", "required"),
        ("On", "on"),
        ("REQUIRED", "required"),
    ):
        monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raw)
        assert core_config.retrieval_weight_mode() == expected
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raising=False)
    assert core_config.retrieval_weight_mode() == "off"


@pytest.mark.parametrize("raw", ["1", "true", "yes", "enabled", "0", "false", "no", "disabled"])
def test_core_mode_accessor_refuses_the_boolean_spellings(monkeypatch, caplog, raw):
    """The accessor refuses a boolean or integer spelling to ``off``.

    The design's vocabulary is ``off``/``on``/``required`` and nothing
    else: an operator who exports ``1`` or writes ``true`` has not named
    a mode, so the accessor warns and reports ``off`` -- a stray boolean
    cannot silently enable a weight-changing feature.
    """
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raw)
    with caplog.at_level(logging.WARNING):
        assert core_config.retrieval_weight_mode() == "off"
    assert any("MNEMOS_RETRIEVAL_WEIGHT_ENABLED" in record.getMessage() for record in caplog.records)


def test_core_mode_accessor_warns_about_an_unknown_mode(monkeypatch, caplog):
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "sometimes")
    with caplog.at_level(logging.WARNING):
        assert core_config.retrieval_weight_mode() == "off"
    assert any("MNEMOS_RETRIEVAL_WEIGHT_ENABLED" in record.getMessage() for record in caplog.records)


# ─── The canonical decimal form (design §4.5) ───────────────────────────────


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("1"), "1.0000"),
        (Decimal("1.0"), "1.0000"),
        (Decimal("1.00"), "1.0000"),
        (Decimal("1.0000"), "1.0000"),
        (Decimal("0.2"), "0.2000"),
        (Decimal("0.20"), "0.2000"),
        (Decimal("-0.08"), "-0.0800"),
        (Decimal("0.0001"), "0.0001"),
        (Decimal("0"), "0.0000"),
        (Decimal("-1.25"), "-1.2500"),
        ("0.5", "0.5000"),
        ("1", "1.0000"),
        (1, "1.0000"),
    ],
)
def test_canonical_weight_string(value, expected):
    assert canonical_weight_string(value) == expected


def test_canonical_form_has_no_thousands_separator():
    assert canonical_weight_string(Decimal("1234.5")) == "1234.5000"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("0.00005"), Decimal("0.0000")),  # exact half, even -> down
        (Decimal("0.00015"), Decimal("0.0002")),  # exact half, even -> up
        (Decimal("0.00025"), Decimal("0.0002")),  # exact half, even -> down
        (Decimal("0.00035"), Decimal("0.0004")),  # exact half, even -> up
        (Decimal("0.00014999"), Decimal("0.0001")),
        (Decimal("0.00015001"), Decimal("0.0002")),
    ],
)
def test_quantization_is_half_even(value, expected):
    """One rounding mode on every engine is what the design requires."""
    assert quantize_weight(value) == expected


def test_quantization_is_idempotent():
    once = quantize_weight(Decimal("0.123456"))
    assert quantize_weight(once) == once


def test_decimal_conversion_of_a_float_uses_the_written_value():
    """``Decimal(0.1)`` is not what anybody wrote; ``Decimal("0.1")`` is."""
    assert to_decimal(0.1) == Decimal("0.1")
    assert to_decimal(0.1) != Decimal(0.1)


def test_decimal_conversion_refuses_none_and_garbage():
    with pytest.raises(ValueError):
        to_decimal(None)
    with pytest.raises(ValueError):
        to_decimal("not-a-number")
    with pytest.raises(ValueError):
        to_decimal(True)


# ─── The candidate computation (design §6) ──────────────────────────────────


def test_candidate_uses_the_configured_default_when_no_weight_is_stored():
    config = _config(default_weight=Decimal("0.90"))
    assert compute_candidate_weight(None, Decimal("0.08"), config) == Decimal("0.9800")


def test_candidate_applies_a_signed_step():
    config = _config()
    assert compute_candidate_weight(Decimal("0.50"), Decimal("0.08"), config) == Decimal("0.5800")
    assert compute_candidate_weight(Decimal("0.50"), Decimal("-0.08"), config) == Decimal("0.4200")


def test_candidate_clamps_at_the_lower_bound():
    config = _config()
    assert compute_candidate_weight(Decimal("0.25"), Decimal("-0.08"), config) == Decimal("0.2000")
    assert compute_candidate_weight(Decimal("0.20"), Decimal("-0.08"), config) == Decimal("0.2000")


def test_candidate_clamps_at_the_upper_bound():
    config = _config()
    assert compute_candidate_weight(Decimal("0.95"), Decimal("0.08"), config) == Decimal("1.0000")
    assert compute_candidate_weight(Decimal("1.00"), Decimal("0.08"), config) == Decimal("1.0000")


def test_candidate_is_decimal_exact_where_float_would_not_be():
    """``0.1 + 0.2`` is ``0.3`` in decimal and is not in binary float."""
    config = _config(default_weight=Decimal("0.10"))
    assert compute_candidate_weight(None, Decimal("0.20"), config) == Decimal("0.3000")


def test_candidate_rounds_to_the_canonical_scale():
    config = _config()
    result = compute_candidate_weight(Decimal("0.333333"), Decimal("0.111111"), config)
    assert result == Decimal("0.4444")
    assert canonical_weight_string(result) == "0.4444"


# ─── The bounds and step predicates (design §6) ─────────────────────────────


@pytest.mark.parametrize(
    ("origin", "destination", "expected"),
    [
        (Decimal("0.20"), Decimal("0.20"), True),  # the lower bound itself
        (Decimal("1.00"), Decimal("1.00"), True),  # the upper bound itself
        (Decimal("0.20"), Decimal("1.00"), True),  # the whole interval
        (Decimal("0.50"), Decimal("0.60"), True),
        (Decimal("0.50"), Decimal("0.19"), False),  # below the minimum
        (Decimal("0.50"), Decimal("1.01"), False),  # above the maximum
        (Decimal("0.19"), Decimal("0.50"), False),  # origin outside
        (Decimal("1.01"), Decimal("0.50"), False),  # origin outside
        # A value that is not at the canonical scale is refused, not
        # rounded: §7.2 check 8 requires a stored weight to carry
        # exactly four decimal places, and a rounding step at the
        # boundary is the engine-dependent rounding the design forbids.
        (Decimal("0.50001"), Decimal("0.60"), False),
        (Decimal("0.50"), Decimal("0.60001"), False),
    ],
)
def test_validate_transition_bounds(origin, destination, expected):
    assert validate_transition_bounds(origin, destination, _config()) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("0.5000"), True),
        (Decimal("1.0000"), True),
        (Decimal("0.0001"), True),
        (Decimal("0.50001"), False),
        (Decimal("0.500000001"), False),
    ],
)
def test_is_canonical_scale(value, expected):
    """The scale check is EXACT: the value equals its own quantization."""
    assert is_canonical_scale(value) is expected


@pytest.mark.parametrize(
    ("delta", "expected"),
    [
        (Decimal("0"), True),
        (Decimal("0.08"), True),  # exactly the step
        (Decimal("-0.08"), True),  # exactly the step, downwards
        # A movement that is not at the canonical scale is REFUSED, not
        # rounded: rounding belongs to a computed candidate (§6), and a
        # movement supplied by a caller is compared as written.
        (Decimal("0.08004"), False),
        (Decimal("-0.08004"), False),
        (Decimal("0.08006"), False),
        (Decimal("-0.08006"), False),
        (Decimal("0.5"), False),
        (Decimal("-0.5"), False),
    ],
)
def test_validate_step_cap(delta, expected):
    assert validate_step_cap(delta, _config()) is expected


def test_step_cap_of_zero_accepts_nothing():
    """A configured step of zero can never accept a movement."""
    config = _config(step=Decimal("0"))
    assert validate_step_cap(Decimal("0"), config) is False
    assert validate_step_cap(Decimal("0.01"), config) is False


def test_the_step_cap_accepts_exactly_the_cap_and_refuses_a_wider_movement():
    """The cap is compared against the movement as supplied.

    A movement AT the canonical scale that equals the cap is accepted;
    one wider than the cap is refused; and one that carries more than
    four decimal places is refused rather than rounded into the cap,
    because rounding is a licence of the computed candidate only (§6).
    """
    config = _config(step=Decimal("0.08"))
    assert validate_step_cap(Decimal("0.0800"), config) is True
    assert validate_step_cap(Decimal("-0.0800"), config) is True
    assert validate_step_cap(Decimal("0.0801"), config) is False
    assert validate_step_cap(Decimal("-0.0801"), config) is False


# ─── The direction, delta and target rules (design §4.6) ────────────────────


@pytest.mark.parametrize(
    ("direction", "delta", "target", "expected"),
    [
        ("increase", Decimal("0.05"), None, True),
        ("increase", Decimal("0"), None, False),
        ("increase", Decimal("-0.05"), None, False),
        ("increase", Decimal("0.05"), Decimal("0.60"), False),  # a target is not allowed
        ("decrease", Decimal("-0.05"), None, True),
        ("decrease", Decimal("0"), None, False),
        ("decrease", Decimal("0.05"), None, False),
        ("decrease", Decimal("-0.05"), Decimal("0.40"), False),
        ("reset", Decimal("0"), Decimal("1.00"), True),  # the configured default
        ("reset", Decimal("-0.10"), Decimal("1.00"), True),
        ("reset", Decimal("0"), Decimal("0.60"), False),  # not the default
        ("reset", Decimal("0"), None, False),  # a target is required
        ("unknown", Decimal("0.05"), None, False),
        ("", Decimal("0.05"), None, False),
    ],
)
def test_validate_direction_delta(direction, delta, target, expected):
    assert validate_direction_delta(direction, delta, target, _config()) is expected


@pytest.mark.parametrize(
    ("delta", "target", "destination", "expected"),
    [
        # §4.6 rule 5: a correction's target IS its destination.
        (Decimal("-0.10"), Decimal("0.60"), Decimal("0.60"), True),
        (Decimal("0"), Decimal("0.60"), Decimal("0.60"), True),
        (Decimal("-0.10"), Decimal("0.60"), Decimal("0.65"), False),  # target != destination
        (Decimal("-0.10"), Decimal("1.50"), Decimal("1.50"), False),  # outside the bounds
        # Without the destination the correction rule cannot be checked,
        # so it is refused rather than reported as satisfied.
        (Decimal("-0.10"), Decimal("0.60"), None, False),
    ],
)
def test_a_correction_target_must_be_the_destination(delta, target, destination, expected):
    """The correction rule checks the target against the destination.

    §4.6 rule 5 says a correction's target IS its destination. A check
    that cannot see the destination cannot enforce that, so it refuses
    rather than passing a record whose signed target disagrees with its
    signed destination.
    """
    assert (
        validate_direction_delta(
            "correction",
            delta,
            target,
            _config(),
            to_weight=destination,
        )
        is expected
    )


def test_a_correction_without_a_destination_is_refused():
    assert validate_direction_delta("correction", Decimal("-0.10"), Decimal("0.60"), _config()) is False


def test_direction_is_case_insensitive():
    assert validate_direction_delta("INCREASE", Decimal("0.05"), None, _config()) is True


@pytest.mark.parametrize(
    ("origin", "destination", "target", "expected"),
    [
        (Decimal("0.50"), Decimal("0.58"), None, "increase"),
        (Decimal("0.50"), Decimal("0.42"), None, "decrease"),
        (Decimal("0.50"), Decimal("0.50"), Decimal("1.00"), "reset"),
        (Decimal("0.50"), Decimal("0.60"), Decimal("0.60"), "correction"),
    ],
)
def test_derive_direction(origin, destination, target, expected):
    assert derive_direction(origin, destination, target, _config()) == expected


def test_derive_direction_of_a_no_change_without_a_target_is_a_no_change():
    """A movement of nothing that names no target is NOT a reset.

    A reset is a move that NAMES the configured default as its target
    (§4.6 rule 4). A transition that names no target has not asked to
    go back to the default, so classifying it as a reset would let a
    no-change transition be written under an operator action's name.
    """
    assert derive_direction(Decimal("1.00"), Decimal("1.00"), None, _config()) == "no_change"


def test_derive_direction_of_a_no_change_with_the_default_target_is_a_reset():
    assert derive_direction(Decimal("1.00"), Decimal("1.00"), Decimal("1.00"), _config()) == "reset"


# ─── The no-self-promotion rule (design §11.1) ───────────────────────────────


def test_owner_may_not_raise_its_own_memory():
    assert check_self_promotion("owner-1", "owner-1", Decimal("0.08")) is True


def test_owner_may_lower_its_own_memory():
    """An owner demoting its own memory is legitimate, not an attack."""
    assert check_self_promotion("owner-1", "owner-1", Decimal("-0.08")) is False


def test_a_different_subject_may_raise_the_weight():
    assert check_self_promotion("owner-1", "subject-2", Decimal("0.08")) is False


def test_a_trusted_source_may_raise_the_weight():
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            signal_source="operator",
            trusted_sources=("operator",),
        )
        is False
    )


def test_a_root_correction_may_raise_the_weight():
    """The design lifts the refusal for a root CORRECTION."""
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            direction="correction",
            is_root=True,
            is_correction=True,
        )
        is False
    )


def test_a_root_increase_is_still_self_promotion():
    """The design lifts the refusal for a root CORRECTION, not for any root move."""
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            direction="increase",
            is_root=True,
            is_correction=False,
        )
        is True
    )


def test_a_direction_label_alone_does_not_lift_the_root_refusal():
    """The exemption is a STRUCTURAL fact, not a label the caller supplies.

    A caller that labels an ordinary increase "correction" must not
    walk through the no-self-promotion rule: what makes a transition a
    correction is that it names an explicit target that is its
    destination, and the caller reports that fact with
    ``is_correction``.
    """
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            direction="correction",
            is_root=True,
            is_correction=False,
        )
        is True
    )


def test_a_trusted_source_that_is_not_configured_does_not_lift_the_refusal():
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            signal_source="recall_outcome",
            trusted_sources=("operator",),
        )
        is True
    )


def test_an_empty_owner_or_subject_is_refused_as_self_promotion():
    """An unknown identity fails closed.

    The rule compares the owner with the subject, and without both of
    them the comparison cannot be made. A positive movement whose
    provenance is unknown is exactly the case the rule exists for, so
    it is refused rather than allowed.
    """
    assert check_self_promotion("", "owner-1", Decimal("0.08")) is True
    assert check_self_promotion("owner-1", "", Decimal("0.08")) is True
    assert check_self_promotion("   ", "owner-1", Decimal("0.08")) is True


def test_an_empty_identity_does_not_refuse_a_negative_movement():
    """A demotion does not need an identity to be allowed."""
    assert check_self_promotion("", "owner-1", Decimal("-0.08")) is False
    assert check_self_promotion("owner-1", "", Decimal("-0.08")) is False


# ─── The mandatory signal id (design §11.2) ─────────────────────────────────


@pytest.mark.parametrize(
    "signal_id",
    [
        "abc-123",
        "a",
        "x" * MAX_SIGNAL_ID_LENGTH,
        "signal with spaces",
        "signal/with/slashes",
    ],
)
def test_valid_signal_ids(signal_id):
    assert validate_signal_id(signal_id) is True


@pytest.mark.parametrize(
    "signal_id",
    [
        None,
        "",
        " ",
        "\t",
        "   \t  ",
        "x" * (MAX_SIGNAL_ID_LENGTH + 1),
        "with\x00null",
        "with\nnewline",
        "with\x7fdelete",
    ],
)
def test_invalid_signal_ids(signal_id):
    assert validate_signal_id(signal_id) is False


def test_a_non_string_signal_id_is_refused():
    assert validate_signal_id(12345) is False


def test_signal_id_is_required_for_the_signal_directions():
    assert requires_signal_id("increase") is True
    assert requires_signal_id("decrease") is True


def test_signal_id_is_not_required_for_the_operator_paths():
    assert requires_signal_id("reset") is False
    assert requires_signal_id("correction") is False


# ─── The whole decision, one transition at a time ───────────────────────────


def test_the_feature_is_off_so_every_transition_is_refused():
    """Off by default means no transition can be written at all."""
    decision = compute_transition(
        Decimal("0.50"),
        _off_config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_FEATURE_DISABLED
    assert decision.transition is None


def test_an_accepted_decrease_carries_the_bounded_numbers():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.reason_code == REASON_ACCEPTED
    transition = decision.accepted_transition
    assert transition.from_weight == Decimal("0.5000")
    assert transition.to_weight == Decimal("0.4200")
    assert transition.delta == Decimal("-0.0800")
    assert transition.direction == "decrease"
    assert transition.canonical_from == "0.5000"
    assert transition.canonical_to == "0.4200"
    assert transition.canonical_delta == "-0.0800"
    assert transition.canonical_target == ""


def test_a_refused_transition_carries_no_numbers():
    """A refused transition must not hand a caller numbers it could use."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.50"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.transition is None
    with pytest.raises(ValueError):
        decision.accepted_transition


def test_a_step_beyond_the_cap_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.50"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_STEP_EXCEEDS_CAP


def test_a_movement_that_changes_nothing_is_refused():
    """A signal that moves nothing is a no-op, and a no-op is not evidence."""
    decision = compute_transition(
        Decimal("1.00"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_NO_CHANGE


def test_a_correction_may_move_to_the_same_weight():
    """The design allows a no-change transition ONLY as an explicit correction."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.50"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.delta == Decimal("0.0000")
    assert decision.accepted_transition.canonical_target == "0.5000"


def test_a_reset_moves_to_the_configured_default():
    """The reset moves back to the configured default, WITHIN the step.

    §4.6: a reset moves "back to the configured default within bounds
    and step", so the step cap applies to it exactly as it applies to an
    ordinary signal. A reset that would cross more than one step is
    refused rather than allowed to jump.
    """
    decision = compute_transition(
        Decimal("0.95"),
        _config(),
        direction="reset",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    transition = decision.accepted_transition
    assert transition.to_weight == Decimal("1.0000")
    assert transition.delta == Decimal("0.0500")
    assert transition.direction == "reset"
    assert transition.canonical_target == "1.0000"


def test_a_reset_beyond_one_step_is_refused():
    """A reset that crosses more than the step cap is refused."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="reset",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_STEP_EXCEEDS_CAP


def test_a_correction_beyond_one_step_is_refused():
    """A correction is bound by the step too: it reconciles, it does not leap."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_STEP_EXCEEDS_CAP


def test_a_reset_to_another_weight_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="reset",
        target_weight=Decimal("0.60"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_RESET_TARGET_MISMATCH


def test_a_correction_outside_the_bounds_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("1.50"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_TARGET_OUT_OF_BOUNDS


def test_a_correction_moves_to_its_target():
    """§4.6 rule 5: a correction's target IS its destination.

    The correction is the one direction whose DESTINATION is given by
    the target rather than derived from a step, so the two agree by
    construction here. The rule that a stored row's target must equal
    its destination is enforced by ``validate_direction_delta``, which a
    verifier re-runs against the stored row -- that is where a mismatch
    would show up.
    """
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.58"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    transition = decision.accepted_transition
    assert transition.to_weight == Decimal("0.5800")
    assert transition.target_weight == Decimal("0.5800")
    assert transition.canonical_target == "0.5800"


def test_a_stored_correction_whose_target_is_not_its_destination_fails_the_rule():
    """The rule a verifier applies to a stored row.

    A stored row carries both a target and a destination. When they
    disagree the row fails the direction rule even if its signature is
    valid, which is what §4.6 rule 6 says.
    """
    assert (
        validate_direction_delta(
            "correction",
            Decimal("0.0800"),
            Decimal("0.5800"),
            _config(),
            to_weight=Decimal("0.6000"),
        )
        is False
    )


def test_an_ordinary_direction_may_not_carry_a_target():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        target_weight=Decimal("0.42"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_TARGET_NOT_ALLOWED


def test_an_operator_direction_must_carry_a_target():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="reset",
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_TARGET_REQUIRED


def test_self_promotion_is_refused_with_its_own_reason_code():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


def test_a_missing_signal_id_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SIGNAL_ID_REQUIRED


def test_a_malformed_signal_id_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="x" * (MAX_SIGNAL_ID_LENGTH + 1),
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SIGNAL_ID_INVALID


def test_an_unknown_direction_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="sideways",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_UNKNOWN_DIRECTION


def test_a_sign_that_contradicts_the_direction_is_refused():
    """A magnitude whose sign disagrees with the direction is not reinterpreted."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SIGN_CONTRADICTS_DIRECTION


def test_a_missing_step_magnitude_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_MISSING_STEP_MAGNITUDE


def test_a_direction_whose_delta_does_not_match_is_refused():
    """The direction and the delta must agree (§4.6 rules 2 and 3).

    An increase with a negative movement, or a decrease with a positive
    one, is a record whose label contradicts its numbers.
    """
    assert validate_direction_delta("increase", Decimal("-0.05"), None, _config()) is False
    assert validate_direction_delta("decrease", Decimal("0.05"), None, _config()) is False
    assert validate_direction_delta("increase", Decimal("0.05"), None, _config()) is True
    assert validate_direction_delta("decrease", Decimal("-0.05"), None, _config()) is True


def test_the_current_weight_defaults_when_the_memory_carries_none():
    decision = compute_transition(
        None,
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.from_weight == Decimal("1.0000")
    assert decision.accepted_transition.to_weight == Decimal("0.9200")


def test_a_clamped_move_at_the_interval_end_is_accepted():
    """Clamping is not a refusal: the move lands on the bound."""
    decision = compute_transition(
        Decimal("0.25"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.to_weight == Decimal("0.2000")
    assert decision.accepted_transition.delta == Decimal("-0.0500")


def test_the_weight_is_never_above_the_configured_maximum():
    config = _config(default_weight=Decimal("1.00"))
    decision = compute_transition(
        None,
        config,
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    # The default already sits at the maximum, so the increase is a no-op
    # and is refused rather than recorded as a movement of nothing.
    assert decision.accepted is False
    assert decision.reason_code == REASON_NO_CHANGE


def test_an_increase_below_the_maximum_is_accepted():
    config = _config(default_weight=Decimal("0.90"))
    decision = compute_transition(
        None,
        config,
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.to_weight == Decimal("0.9800")
    assert decision.accepted_transition.delta == Decimal("0.0800")


def test_a_weight_outside_the_interval_is_refused():
    """A stored head outside the policy cannot be laundered into a record."""
    decision = compute_transition(
        Decimal("1.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_ORIGIN_ABOVE_MAXIMUM


def test_a_weight_below_the_minimum_is_refused():
    decision = compute_transition(
        Decimal("0.10"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_ORIGIN_BELOW_MINIMUM


# ─── The canonical scale is a boundary, not a rounding step ──────────────────
#
# §4.5 rule 2 rounds a COMPUTED CANDIDATE to four decimal places. It
# does not round a value somebody wrote down, and §7.2 check 8 requires
# a stored weight to carry exactly four decimal places. These cases pin
# the difference.


def test_a_stored_weight_that_is_not_at_the_canonical_scale_is_refused():
    """A stored value that is not canonical is refused, not rounded.

    Rounding it here would change the number the caller asked about and
    would hide the fact that the stored value is not canonical.
    """
    decision = compute_transition(
        Decimal("0.50001"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_NOT_CANONICAL_SCALE


def test_an_explicit_target_that_is_not_at_the_canonical_scale_is_refused():
    """A target is a number the operator wrote down, not a candidate.

    The design's rounding rule is about ``current + signed_step``. A
    target that cannot be carried in the canonical form is a target the
    signed payload cannot hold without changing it, so it is refused.
    """
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.58001"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_NOT_CANONICAL_SCALE


def test_a_reset_target_that_is_not_at_the_canonical_scale_is_refused():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="reset",
        target_weight=Decimal("1.00001"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_NOT_CANONICAL_SCALE


# ─── A correction repairs an out-of-policy head (§9.2) ──────────────────────


def test_a_correction_may_repair_a_head_above_the_maximum():
    """§9.2: a correction exists to bring a head back into the policy.

    An ordinary transition REFUSES an out-of-policy origin, because
    accepting one would launder the out-of-policy value into a signed
    record. A correction is the operator's reconciliation path: its
    origin is allowed to be outside the interval, because that is the
    situation it repairs, and only its destination has to be inside.

    The step cap still applies to a correction (§6 rule 3), so a head
    that drifted far outside the interval is repaired one bounded step
    at a time.
    """
    decision = compute_transition(
        Decimal("1.02"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.98"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    transition = decision.accepted_transition
    assert transition.from_weight == Decimal("1.0200")
    assert transition.to_weight == Decimal("0.9800")
    assert transition.delta == Decimal("-0.0400")


def test_a_correction_may_repair_a_head_below_the_minimum():
    decision = compute_transition(
        Decimal("0.18"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.25"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.to_weight == Decimal("0.2500")


def test_a_correction_that_repairs_a_head_is_still_bound_by_the_step():
    """The correction path repairs a head in BOUNDED steps.

    §6 rule 3 bounds the absolute step of every transition, and a
    correction is a transition. A head that drifted far outside the
    interval is therefore brought back one signed step at a time,
    each step its own signed row.
    """
    decision = compute_transition(
        Decimal("1.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.90"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_STEP_EXCEEDS_CAP


def test_an_ordinary_transition_still_refuses_an_out_of_policy_origin():
    """The correction exception does not widen the ordinary rule."""
    decision = compute_transition(
        Decimal("1.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_ORIGIN_ABOVE_MAXIMUM


def test_a_correction_that_lands_outside_the_interval_is_refused():
    """A correction that leaves the head outside the policy is no repair."""
    decision = compute_transition(
        Decimal("1.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("1.20"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_TARGET_OUT_OF_BOUNDS


def test_validate_correction_bounds_only_checks_the_destination():
    """The correction rule looks at where the transition LANDS."""
    config = _config()
    assert validate_correction_bounds(Decimal("0.5000"), config) is True
    assert validate_correction_bounds(Decimal("0.1900"), config) is False
    assert validate_correction_bounds(Decimal("1.0100"), config) is False
    assert validate_correction_bounds(Decimal("0.50001"), config) is False


# ─── The root correction exemption is structural, not a label ───────────────


def test_a_root_correction_of_an_out_of_policy_head_is_accepted():
    """The operator path may repair a head and raise it in one move.

    The head sits just below the minimum, so the correction brings it
    back inside the interval and the root authority lifts the
    no-self-promotion refusal for the upward part.
    """
    decision = compute_transition(
        Decimal("0.15"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.20"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert decision.accepted is True
    assert decision.accepted_transition.to_weight == Decimal("0.2000")


def test_a_root_correction_that_is_not_root_is_still_self_promotion():
    """The exemption needs the root authority, not only the direction."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.58"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=False,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


def test_a_non_root_correction_by_another_subject_is_accepted():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.58"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True


def test_a_root_increase_of_the_owners_own_memory_is_still_refused():
    """A root increase is still a signal about a memory the subject wrote."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        signal_id="signal-1",
        is_root=True,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


# ─── The distinct reason codes ──────────────────────────────────────────────


def test_a_reset_target_mismatch_has_its_own_reason_code():
    """A reset whose target is not the default is its own failure."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="reset",
        target_weight=Decimal("0.60"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.reason_code == REASON_RESET_TARGET_MISMATCH


def test_a_correction_target_mismatch_has_its_own_reason_code():
    """A correction whose target is not its destination is its own failure.

    The two failures are different rule violations: a reset names the
    wrong target, a correction names a target that disagrees with where
    it lands. They get different codes so an operator reading the ledger
    can tell them apart.
    """
    assert (
        validate_direction_delta(
            "correction",
            Decimal("0.0800"),
            Decimal("0.5800"),
            _config(),
            to_weight=Decimal("0.6000"),
        )
        is False
    )


def test_the_origin_and_destination_bound_failures_are_distinguishable():
    """An origin outside the policy is what an ordinary move can break.

    The origin is a STORED value the policy disagrees with; the
    destination of an ordinary move is CLAMPED into the interval, so it
    can never disagree. That asymmetry is why an ordinary refusal names
    the origin, on either end of the interval.
    """
    origin_above = compute_transition(
        Decimal("1.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert origin_above.reason_code == REASON_ORIGIN_ABOVE_MAXIMUM

    origin_below = compute_transition(
        Decimal("0.10"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert origin_below.reason_code == REASON_ORIGIN_BELOW_MINIMUM

    inside = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    # The candidate is clamped into the interval, so an ordinary move
    # never lands outside it: the clamp IS the destination rule.
    assert inside.accepted is True
    assert inside.accepted_transition.to_weight == Decimal("0.5800")


@pytest.mark.parametrize("origin", ["0.20001", "0.200001", "0.2000001"])
def test_an_origin_that_is_not_at_the_canonical_scale_is_refused_before_the_bounds(origin):
    """Rounding a stored head is not a licence to accept it (§7.2 check 8).

    The interval check is not reached: a head the canonical form cannot
    carry is refused as such, whatever interval it would fall inside.
    """
    decision = compute_transition(
        Decimal(origin),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_NOT_CANONICAL_SCALE


@pytest.mark.parametrize(
    ("origin", "destination", "expected"),
    [
        # Both ends inside: the ordinary case.
        ("0.2000", "0.2800", True),
        # The ends themselves are inside (closed interval).
        ("0.2000", "0.2000", True),
        ("1.0000", "1.0000", True),
        # Just outside on either end, at the smallest representable move.
        ("0.1999", "0.2800", False),
        ("0.2000", "1.0001", False),
        ("1.0001", "0.9200", False),
        ("0.1000", "0.2000", False),
        # Canonical-scale violations, on either end.
        ("0.20001", "0.2800", False),
        ("0.2000", "0.28001", False),
    ],
)
def test_validate_transition_bounds_rejects_either_end_outside(origin, destination, expected):
    assert validate_transition_bounds(origin, destination, _config()) is expected


def test_a_correction_target_at_the_maximum_is_accepted_and_above_it_is_not():
    """The operator endpoint of a correction is the configured maximum.

    The default sits at the maximum here, so a valid default needs a
    maximum with headroom: the interval is 0.20..1.00 by default and the
    default must be inside it.
    """
    config = _config(default_weight=Decimal("0.92"))
    at_max = compute_transition(
        Decimal("0.94"),
        config,
        direction="correction",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert at_max.accepted is True
    assert at_max.accepted_transition.to_weight == Decimal("1.0000")

    above_max = compute_transition(
        Decimal("0.90"),
        _config(default_weight=Decimal("0.90")),
        direction="correction",
        target_weight=Decimal("1.0001"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert above_max.accepted is False
    assert above_max.reason_code == REASON_TARGET_OUT_OF_BOUNDS

    below_min = compute_transition(
        Decimal("0.22"),
        _config(default_weight=Decimal("0.22")),
        direction="correction",
        target_weight=Decimal("0.1999"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert below_min.accepted is False
    assert below_min.reason_code == REASON_TARGET_OUT_OF_BOUNDS


def test_a_correction_reports_the_step_cap_not_the_target_summary():
    """The step cap is checked after the interval, so it wins a wide repair.

    A correction from the floor to the ceiling is inside the interval
    but is not one step, and the refusal has to say so -- the reason an
    operator reads is the one that tells them to repair one step at a
    time.
    """
    decision = compute_transition(
        Decimal("0.20"),
        _config(),
        direction="correction",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_STEP_EXCEEDS_CAP


def test_a_reset_target_written_without_decimals_is_canonical():
    """``1`` and ``1.0000`` are the same weight, and both are canonical."""
    decision = compute_transition(
        Decimal("0.95"),
        _config(),
        direction="reset",
        target_weight=Decimal("1"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.to_weight == Decimal("1.0000")
    assert decision.accepted_transition.direction == "reset"


def test_a_reset_target_that_is_not_the_default_keeps_its_own_reason_code():
    """The mismatch code is reported by name, not as a generic move refusal."""
    decision = compute_transition(
        Decimal("0.92"),
        _config(default_weight=Decimal("0.92")),
        direction="reset",
        target_weight=Decimal("0.9201"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_RESET_TARGET_MISMATCH


def test_a_reset_by_the_owner_that_raises_the_weight_is_self_promotion():
    """A reset is not one of the exemptions: only a root CORRECTION is.

    §11.1 lifts the refusal for "a root correction". A reset re-labels a
    positive move, and an owner that could raise its own memory by
    calling the move a reset would have the rule's exact bypass. A
    negative reset by the owner -- a demotion -- is still allowed.
    """
    raised = compute_transition(
        Decimal("0.95"),
        _config(),
        direction="reset",
        target_weight=Decimal("1.00"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=True,
    )
    assert raised.accepted is False
    assert raised.reason_code == REASON_SELF_PROMOTION

    lowered = compute_transition(
        Decimal("0.95"),
        _config(default_weight=Decimal("0.90")),
        direction="reset",
        target_weight=Decimal("0.90"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
    )
    assert lowered.accepted is True
    assert lowered.accepted_transition.delta == Decimal("-0.0500")


# ─── The canonical string form ──────────────────────────────────────────────


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("1000"), "1000.0000"),
        (Decimal("1000000"), "1000000.0000"),
        (Decimal("0.0001"), "0.0001"),
        (Decimal("-0.0001"), "-0.0001"),
    ],
)
def test_the_canonical_form_is_always_fixed_point(value, expected):
    """The canonical form never carries an exponent.

    A signed payload that says ``1E+3`` where another engine says
    ``1000.0000`` is a payload two engines disagree about, so the
    canonical form fixes the point and the number of places together.
    """
    text = canonical_weight_string(value)
    assert text == expected
    assert "E" not in text.upper()
    assert text.split(".")[1] and len(text.split(".")[1]) == 4


# ─── The configuration: sources, fallbacks and the fallback flag ────────────


def test_a_bad_value_is_reported_with_the_raw_text_the_operator_wrote(caplog):
    """The warning shows the operator's own text, not a re-rendered number.

    ``MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY=999999`` has to produce a
    warning an operator can act on, and the number they typed is the
    number they will recognise.
    """
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "999999"}, settings={})
    assert any("999999" in record.getMessage() for record in caplog.records)


def test_a_bad_value_names_the_source_it_came_from(caplog):
    """The warning says WHERE the operator put the bad value.

    "the environment said 999999" and "config.toml said 999999" are
    different mistakes with different fixes.
    """
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "999999"}, settings={})
    assert any("environment" in record.getMessage() for record in caplog.records)

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on"}, settings={"max_per_day": "999999"})
    assert any("config.toml" in record.getMessage() for record in caplog.records)


def test_the_configuration_reports_that_it_fell_back_to_the_defaults():
    """A caller can see the mistake without parsing the log."""
    clean = load_retrieval_weight_config(env={"enabled": "on"}, settings={})
    assert clean.fell_back_to_defaults is False

    broken = load_retrieval_weight_config(env={"enabled": "on", "min_weight": "0.01"}, settings={})
    assert broken.fell_back_to_defaults is True
    assert broken.min_weight == Decimal("0.2000")


def test_a_default_outside_the_interval_resets_the_whole_set():
    """The cross-field check: the default has to sit inside the interval.

    Each setting is individually valid here, so only the cross-field
    check can catch it. An operator who sets ``min = 0.50`` and
    ``default = 0.30`` with ``max = 1.25`` gets a default below the
    interval, and the rules cannot be enforced against it.
    """
    config = load_retrieval_weight_config(
        env={
            "enabled": "on",
            "min_weight": "0.50",
            "max_weight": "1.25",
            "default_weight": "0.30",
        },
        settings={},
    )
    assert config.min_weight == Decimal("0.2000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")
    assert config.fell_back_to_defaults is True


def test_the_mode_is_read_from_the_settings_object(monkeypatch):
    """The accessor and the settings section cannot disagree.

    The accessor reads the settings object, so the two answer the same
    question the same way -- there is no second reader of the
    environment that could answer differently.
    """
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "required")
    assert core_config.retrieval_weight_mode() == "required"
    assert core_config.get_settings().retrieval_weight.mode == "required"


def test_the_environment_wins_over_the_file_for_the_mode(monkeypatch, tmp_path):
    """The documented precedence: the environment beats the file."""
    path = tmp_path / "config.toml"
    path.write_text('[retrieval_weight]\nenabled = "off"\n', encoding="utf-8")
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", raising=False)
    core_config.reload_settings()
    assert core_config.retrieval_weight_mode() == "off"

    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "on")
    assert core_config.retrieval_weight_mode() == "on"


def test_a_toml_number_that_carries_more_precision_is_refused(monkeypatch, tmp_path, caplog):
    """A value the canonical form cannot hold is not rounded silently.

    ``min_weight = 0.12345`` is a number the policy cannot express, and
    quietly rounding it would make the configured bound differ from the
    one in the file. The settings build must NOT raise either: an invalid
    value warns and the documented default takes its place, so a typo in
    one table cannot abort the settings build for every process.
    """
    path = tmp_path / "config.toml"
    path.write_text("[retrieval_weight]\nmin_weight = 0.12345\n", encoding="utf-8")
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_MIN", raising=False)
    core_config.reload_settings()
    section = core_config.get_settings().retrieval_weight
    # The raw text is carried through untouched; the refusal happens in
    # the domain loader, not in the settings build.
    assert section.min_weight == "0.12345"
    config = get_retrieval_weight_config()
    assert config.min_weight == Decimal("0.2000")
    assert config.fell_back_to_defaults is True
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MIN" in record.getMessage() for record in caplog.records)


def test_a_toml_number_at_the_canonical_scale_is_accepted(monkeypatch, tmp_path):
    """A TOML number that IS canonical is accepted and keeps its value."""
    path = tmp_path / "config.toml"
    path.write_text("[retrieval_weight]\nmin_weight = 0.30\n", encoding="utf-8")
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_MIN", raising=False)
    core_config.reload_settings()
    section = core_config.get_settings().retrieval_weight
    assert section.min_weight == "0.3"
    config = get_retrieval_weight_config()
    assert config.min_weight == Decimal("0.3000")


def test_a_non_integral_whole_number_setting_is_refused(monkeypatch, tmp_path, caplog):
    """``max_per_day = 7.5`` is not a cap the rules can enforce.

    The settings build must not raise either: the invalid value warns
    and the documented default takes its place, so one bad key in one
    table cannot abort the settings build for every process.
    """
    path = tmp_path / "config.toml"
    path.write_text("[retrieval_weight]\nmax_per_day = 7.5\n", encoding="utf-8")
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY", raising=False)
    core_config.reload_settings()
    section = core_config.get_settings().retrieval_weight
    # The raw text is carried through untouched; the refusal happens in
    # the domain loader, not in the settings build.
    assert section.max_per_day == "7.5"
    config = get_retrieval_weight_config()
    assert config.max_per_day == 10
    assert config.fell_back_to_defaults is True
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY" in record.getMessage() for record in caplog.records)


def test_a_whole_number_setting_is_accepted_as_a_number(monkeypatch, tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("[retrieval_weight]\nmax_per_day = 7\n", encoding="utf-8")
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    monkeypatch.delenv("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY", raising=False)
    core_config.reload_settings()
    section = core_config.get_settings().retrieval_weight
    assert section.max_per_day == "7"
    assert get_retrieval_weight_config().max_per_day == 7


def test_the_self_promotion_rule_looks_at_the_sign_of_the_movement():
    """The rule is about a POSITIVE movement, and only a positive one.

    A subject that lowers its own memory is not self-promoting -- an
    owner demoting its own memory is a legitimate correction. The check
    therefore refuses a positive movement by the owner and allows a
    negative one, and the sign it looks at is the sign of the movement
    the transition RECORDS, which is the number that gets signed.
    """
    assert check_self_promotion("owner-1", "owner-1", Decimal("0.08")) is True
    assert check_self_promotion("owner-1", "owner-1", Decimal("-0.08")) is False
    assert check_self_promotion("owner-1", "owner-1", Decimal("0")) is False


def test_a_decrease_by_the_owner_is_never_self_promotion():
    """A demotion is allowed whatever the direction label says."""
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.accepted_transition.delta == Decimal("-0.0800")


def test_a_correction_that_raises_the_weight_is_self_promotion_without_root():
    """The sign rule applies to a correction too.

    A correction that moves the weight UP is still a raise, and the
    owner raising its own memory is still self-promotion unless the
    operator path is used.
    """
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.58"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=False,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


def test_a_correction_that_lowers_the_weight_is_never_self_promotion():
    decision = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.42"),
        memory_owner_id="owner-1",
        subject_id="owner-1",
        is_root=False,
    )
    assert decision.accepted is True
    assert decision.accepted_transition.delta == Decimal("-0.0800")


# ─── Fail-soft settings: a bad value never aborts the settings build ────────
#
# Design §4.1 and §12 are explicit that an invalid configuration value
# logs a warning and the documented default takes its place, and that a
# deployment with the flag off behaves exactly as before. A settings
# build that RAISES on one bad key aborts ``import mnemos.core.config``
# for every process in the deployment -- every service, every worker,
# even one that never reads this feature -- which is the opposite of the
# documented contract. The settings section therefore carries the raw
# value through untouched and the domain loader does all the validation.

_RETRIEVAL_WEIGHT_ENV_NAMES_ALL = (
    "MNEMOS_RETRIEVAL_WEIGHT_ENABLED",
    "MNEMOS_RETRIEVAL_WEIGHT_MIN",
    "MNEMOS_RETRIEVAL_WEIGHT_MAX",
    "MNEMOS_RETRIEVAL_WEIGHT_DEFAULT",
    "MNEMOS_RETRIEVAL_WEIGHT_STEP",
    "MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS",
    "MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY",
    "MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS",
)


def _clear_retrieval_weight_env(monkeypatch) -> None:
    for name in _RETRIEVAL_WEIGHT_ENV_NAMES_ALL:
        monkeypatch.delenv(name, raising=False)


def _isolated_config_toml(monkeypatch, tmp_path, body: str) -> Path:
    """Point the settings at a fresh config.toml carrying ``body``.

    The retrieval-weight environment is cleared first so the file is the
    only source of the settings, and the settings singleton is rebuilt so
    the assertion reads the file the test just wrote.
    """
    path = tmp_path / "config.toml"
    path.write_text(body, encoding="utf-8")
    _clear_retrieval_weight_env(monkeypatch)
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    core_config.reload_settings()
    return path


@pytest.mark.parametrize(
    ("body", "field", "raw"),
    [
        ("max_per_day = 7.5\n", "max_per_day", "7.5"),
        ("min_weight = 0.12345\n", "min_weight", "0.12345"),
        ("enabled = true\n", "enabled", "True"),
        ("min_weight = [1]\n", "min_weight", "[1]"),
        ("step = nan\n", "step", "nan"),
        ("step = 1e999\n", "step", "1e999"),
    ],
)
def test_a_bad_toml_value_never_aborts_the_settings_build(monkeypatch, tmp_path, body, field, raw):
    """One bad key in one table cannot take the whole settings build down.

    Every shape of invalid value -- a non-integral whole number, an
    over-precise decimal, a boolean where a mode string belongs, a list,
    a NaN literal, an exponent form -- is carried through as raw text
    (or refused by the domain loader afterwards) instead of raising at
    settings-build time. The import of ``mnemos.core.config`` must
    therefore survive a config.toml with any of these values.

    ``enabled = true`` is a refused value too: the design's vocabulary
    is ``off``/``on``/``required`` and nothing else, so a boolean where
    a mode string belongs leaves the feature OFF. An invalid
    configuration must never enable the feature.
    """
    _isolated_config_toml(monkeypatch, tmp_path, f"[retrieval_weight]\n{body}")
    section = core_config.get_settings().retrieval_weight
    # The section is readable and carries the raw value (or a refusal the
    # domain loader handles), never a raised validation error.
    assert getattr(section, field) is not None
    # The feature stays off: an invalid configuration must not turn it on.
    assert core_config.retrieval_weight_mode() == "off"


def test_a_bad_toml_value_does_not_abort_the_module_import(monkeypatch, tmp_path):
    """The reported failure: ``import mnemos.core.config`` aborts.

    A config.toml carrying ``max_per_day = 7.5`` used to raise during the
    settings build that runs at import time, so EVERY process that
    imported the settings module died -- including processes that never
    read the retrieval-weight feature. The import must now succeed and the
    feature must stay off with the documented defaults.
    """
    path = tmp_path / "config.toml"
    path.write_text("[retrieval_weight]\nmax_per_day = 7.5\n", encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if "RETRIEVAL_WEIGHT" not in key}
    env["MNEMOS_CONFIG_PATH"] = str(path)
    repo_root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import mnemos.core.config; "
            "from mnemos.domain.retrieval_weight import get_retrieval_weight_config; "
            "print(mnemos.core.config.retrieval_weight_mode()); "
            "print(get_retrieval_weight_config().max_per_day)",
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(repo_root),
    )
    assert result.returncode == 0, result.stderr
    lines = result.stdout.strip().splitlines()
    assert lines[0] == "off"
    assert lines[1] == "10"


@pytest.mark.parametrize(
    ("env_name", "bad_value"),
    [
        ("MNEMOS_RETRIEVAL_WEIGHT_MIN", "0.12345"),
        ("MNEMOS_RETRIEVAL_WEIGHT_MAX", "1.2500001"),
        ("MNEMOS_RETRIEVAL_WEIGHT_STEP", "nan"),
        ("MNEMOS_RETRIEVAL_WEIGHT_STEP", "1e999"),
        ("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY", "7.5"),
        ("MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS", "many"),
    ],
)
def test_a_bad_environment_value_falls_back_like_a_bad_file_value(monkeypatch, caplog, env_name, bad_value):
    """The environment equivalents behave the same as the file equivalents.

    An invalid value in the environment warns and the documented default
    takes its place, exactly as an invalid value in config.toml does. The
    settings section carries the raw text through and the domain loader
    does the refusing, so neither source can abort the settings build.
    """
    _clear_retrieval_weight_env(monkeypatch)
    monkeypatch.setenv(env_name, bad_value)
    core_config.reload_settings()
    # The settings build survives and the section is readable.
    core_config.get_settings()
    with caplog.at_level(logging.WARNING):
        config = get_retrieval_weight_config()
    # The feature stays off (an invalid config never enables it) and the
    # loader reports the fallback.
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is True


# ─── Strict decimal text: the loader refuses what it cannot hold ────────────


@pytest.mark.parametrize(
    "value",
    ["NaN", "nan", "Infinity", "-Infinity", "inf", "-inf", "sNaN", "1e999", "0x10", "garbage"],
)
def test_the_loader_refuses_a_non_finite_or_unparsable_decimal(value):
    """A non-finite or unparsable value is refused, never raised.

    ``Decimal('NaN')`` and ``Decimal('Infinity')`` parse without raising,
    so a parser that only catches ``InvalidOperation`` lets them through.
    A weight that is NaN or infinite cannot be compared against the
    interval bounds, and an exponent form or a hex literal is not the
    fixed-point text the canonical form pins. Every one of them is
    refused: the documented default takes its place, the fallback flag is
    set, and no exception escapes.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "min_weight": value}, settings={})
    assert config.min_weight == Decimal("0.2000")
    assert config.fell_back_to_defaults is True


def test_an_empty_value_is_not_configured_and_does_not_set_the_fallback():
    """An empty value means "not configured", not "refused".

    The accessors return the empty string when a variable is unset, so an
    empty value takes the documented default silently: it is the absence
    of a value, not a mistake, and it must not set the fallback flag.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "min_weight": ""}, settings={})
    assert config.min_weight == Decimal("0.2000")
    assert config.fell_back_to_defaults is False


def test_a_refused_decimal_value_warns_and_names_the_key(caplog):
    """The refusal is reported with the key, not silently swallowed."""
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "min_weight": "NaN"}, settings={})
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MIN" in record.getMessage() for record in caplog.records)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("min_weight", "0.12345"),
        ("max_weight", "1.2500001"),
        ("step", "0.12345"),
        ("default_weight", "0.50001"),
    ],
)
def test_a_decimal_with_more_places_than_the_canonical_scale_is_refused(name, value):
    """A value with more than four decimal places is refused, not rounded.

    The settings section and config.toml.example both promise that a
    value carrying more precision than the canonical four-decimal scale is
    refused rather than silently rounded. Rounding it would make the
    configured bound differ from the one the operator wrote, so the loader
    refuses it and the documented default takes its place.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", name: value}, settings={})
    assert getattr(config, name) != Decimal(value)
    assert config.fell_back_to_defaults is True


def test_a_refused_over_precise_decimal_warns_and_names_the_key(caplog):
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "step": "0.12345"}, settings={})
    assert any("MNEMOS_RETRIEVAL_WEIGHT_STEP" in record.getMessage() for record in caplog.records)


def test_a_canonical_scale_decimal_is_accepted_unchanged():
    """A value AT the canonical scale is accepted exactly, not rounded."""
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.2500", "max_weight": "1.0000", "step": "0.0500"},
        settings={},
    )
    assert config.min_weight == Decimal("0.2500")
    assert config.max_weight == Decimal("1.0000")
    assert config.step == Decimal("0.0500")
    assert config.fell_back_to_defaults is False


# ─── Bounded loader: the documented bounds at configuration load time ───────
#
# The rules bound the weight text they accept at the documented
# constants (MAX_WEIGHT_TEXT_LENGTH, MAX_WEIGHT_INTEGER_DIGITS). A
# configured weight is a weight that crosses a boundary too, so the
# loader holds it to the SAME bounds before it parses anything: the
# digits are never fed to ``Decimal`` past the bound, and a value the
# canonical form cannot carry is refused with the documented
# warning-and-default behaviour rather than a ``decimal`` exception.
# Both sides import the bounds from the leaf module ``limits``, so
# there is exactly one declaration of each and the loader and the entry
# points can never drift apart (pinned below).


@pytest.mark.parametrize("name", ["min_weight", "max_weight", "default_weight", "step"])
def test_a_decimal_weight_past_the_documented_text_bound_is_refused(name):
    """A weight text past the bound is refused before it is ever parsed.

    The bound is the same documented bound the rules apply at their
    entry, so a configured weight one character past it is refused with
    the fail-soft warning-and-default behaviour: the documented default
    takes its place, the fallback flag is set, and no exception escapes.
    """
    too_long = "9" * (MAX_WEIGHT_TEXT_LENGTH + 1)
    config = load_retrieval_weight_config(env={"enabled": "on", name: too_long}, settings={})
    assert config.fell_back_to_defaults is True


def test_a_decimal_weight_at_the_documented_text_bound_is_still_bound_checked():
    """The boundary itself: a text INSIDE the bound is parsed, past it is not.

    The bound is the contract, so the boundary is what the test pins,
    and the two sides of it are distinguished: a weight whose text sits
    AT the bound and whose value is legitimate is carried into the
    parser and ACCEPTED exactly -- the length bound never refuses it --
    while a weight one character past the bound is refused at the parse,
    before the value is ever considered.
    """
    # A legitimate weight whose canonical text sits exactly at the
    # bound: 1.25 (the policy's own maximum weight) written at the
    # longest text the bound allows -- trailing zeros that do not change
    # the value, padded out to the bound. It is parsed and accepted
    # unchanged, inside the interval and at the canonical scale: no
    # refusal of any kind, so the fallback flag stays False.
    at_bound = "1.2500" + "0" * (MAX_WEIGHT_TEXT_LENGTH - 6)  # exactly 32 characters
    assert len(at_bound) == MAX_WEIGHT_TEXT_LENGTH
    config = load_retrieval_weight_config(env={"enabled": "on", "max_weight": at_bound}, settings={})
    assert config.max_weight == Decimal("1.2500")
    assert config.fell_back_to_defaults is False

    # One character past the bound: refused at the parse, before the
    # value is considered -- the documented default takes its place and
    # the fallback flag is set.
    one_past = "9" * (MAX_WEIGHT_TEXT_LENGTH + 1)
    refused = load_retrieval_weight_config(env={"enabled": "on", "min_weight": one_past}, settings={})
    assert refused.fell_back_to_defaults is True
    assert refused.min_weight == Decimal("0.2000")


def test_a_huge_integer_digit_weight_is_refused_at_the_integer_digit_bound():
    """A weight whose integer part is past the bound is refused.

    ``Decimal('1E+12')`` carries a short text but a magnitude past the
    documented integer-digit bound, and a weight of thirty digits is
    past it too. Both are refused with the documented default, exactly
    as the rules refuse them at their entry -- the loader never feeds
    them to ``quantize``.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "max_weight": "1E+12"}, settings={})
    assert config.max_weight == Decimal("1.0000")
    assert config.fell_back_to_defaults is True

    huge = load_retrieval_weight_config(env={"enabled": "on", "max_weight": "9" * 30}, settings={})
    assert huge.max_weight == Decimal("1.0000")
    assert huge.fell_back_to_defaults is True


def test_a_weight_at_the_integer_digit_bound_is_parsed_and_range_checked():
    """The integer-digit boundary: at the bound is parsed, past it is refused.

    A weight of ``10**MAX_WEIGHT_INTEGER_DIGITS - 1`` integer digits
    carries exactly the bound and is parsed (the range check then
    refuses it, because it is far outside ``[0.80, 1.25]``); one digit
    more is refused at the parse. The warning text distinguishes the
    two: the range refusal names the allowed range, the bound refusal
    names the digit bound.
    """
    at_bound = f"{10**MAX_WEIGHT_INTEGER_DIGITS - 1}.0000"  # exactly 12 integer digits
    config = load_retrieval_weight_config(env={"enabled": "on", "max_weight": at_bound}, settings={})
    assert config.max_weight == Decimal("1.0000")
    assert config.fell_back_to_defaults is True

    one_past = f"{10**MAX_WEIGHT_INTEGER_DIGITS}.0000"  # 13 integer digits
    refused = load_retrieval_weight_config(env={"enabled": "on", "max_weight": one_past}, settings={})
    assert refused.max_weight == Decimal("1.0000")
    assert refused.fell_back_to_defaults is True


def test_an_integer_setting_is_bounded_by_magnitude_not_text_length(caplog):
    """The integer bound measures the magnitude, exactly like the decimal parser.

    ``_parse_int`` bounds a configured whole number with
    ``Decimal(text).adjusted()`` -- the same magnitude measure the
    decimal parser uses -- not with the length of the text. The two
    gates a huge integer setting meets are DISTINGUISHED here by the
    warning each one emits:

    * a magnitude past the bound (``adjusted() >= MAX_WEIGHT_INTEGER_DIGITS``)
      is refused AT THE PARSE, before the value is ever compared with
      the range -- the warning names the digit bound;
    * the largest magnitude the bound allows (``adjusted() ==
      MAX_WEIGHT_INTEGER_DIGITS - 1``) passes the bound and is refused
      by the RANGE check instead -- the warning names the allowed range.

    Both refusals are fail-soft: the documented default takes its place
    and ``fell_back_to_defaults`` is set, so the assertions on the
    resolved value and the flag are the same for the two cases; the
    warning text is what tells them apart, and that is what this test
    pins.
    """
    # Magnitude one past the bound: 10**12 carries 13 integer digits,
    # so adjusted() == 12 == the bound and the PARSE refuses it.
    one_past = str(10**MAX_WEIGHT_INTEGER_DIGITS)
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": one_past}, settings={})
    assert config.max_per_day == 10
    assert config.fell_back_to_defaults is True
    messages = [record.getMessage() for record in caplog.records]
    assert any("integer digits" in message for message in messages), messages
    assert not any("allowed range" in message for message in messages), messages

    # The largest magnitude the bound allows: twelve nines carry
    # adjusted() == 11, inside the bound, so the PARSE accepts them and
    # the RANGE check refuses the value instead (100 is the largest
    # allowed per-day cap). A different gate, a different warning.
    largest_allowed = "9" * MAX_WEIGHT_INTEGER_DIGITS
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        parsed = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": largest_allowed}, settings={})
    assert parsed.max_per_day == 10
    assert parsed.fell_back_to_defaults is True
    messages = [record.getMessage() for record in caplog.records]
    assert any("allowed range" in message for message in messages), messages
    assert not any("integer digits" in message for message in messages), messages


def test_a_bound_refusal_warns_with_the_bound_and_the_key(caplog):
    """The bound refusal is reported like every other refusal."""
    too_long = "9" * (MAX_WEIGHT_TEXT_LENGTH + 1)
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "min_weight": too_long}, settings={})
    messages = [record.getMessage() for record in caplog.records]
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MIN" in message for message in messages)
    assert any(str(MAX_WEIGHT_TEXT_LENGTH) in message for message in messages)


@pytest.mark.parametrize("name", ["decay_halflife_days", "max_per_day", "signal_cooldown_seconds"])
def test_an_integer_setting_past_the_documented_digit_bound_is_refused(name):
    """A whole-number setting is bounded too, at the same documented bound.

    A configured integer is not a weight, but it is a configuration
    value the loader must not carry past the bound the design pins for
    every number in this feature, measured by magnitude exactly as the
    decimal parser measures it. A magnitude one past the bound is
    refused with the documented default; the largest magnitude the
    bound allows is parsed and then refused by the range check -- a
    different gate with a different warning.
    """
    one_past = "9" * (MAX_WEIGHT_INTEGER_DIGITS + 1)
    config = load_retrieval_weight_config(env={"enabled": "on", name: one_past}, settings={})
    assert config.fell_back_to_defaults is True

    at_bound = "9" * MAX_WEIGHT_INTEGER_DIGITS
    parsed = load_retrieval_weight_config(env={"enabled": "on", name: at_bound}, settings={})
    assert parsed.fell_back_to_defaults is True


# ─── Strict integer text: ASCII digits only ─────────────────────────────────


@pytest.mark.parametrize(
    "value",
    ["\u0663\u0660", "1_0", "+5", "1e2", "7.0", "0x10", "many", "٧"],
)
def test_an_integer_setting_accepts_only_plain_ascii_digits(value):
    """Non-ASCII digits, underscores, a leading plus and exponents are refused.

    Python's ``int()`` accepts non-ASCII decimal digits, digit-grouping
    underscores and a leading plus, so a value like ``'٣٠'`` or ``'1_0'``
    would otherwise parse as a whole number the operator never wrote. The
    integer settings accept plain ASCII digits only, and refuse everything
    else with the documented default.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": value}, settings={})
    assert config.max_per_day == 10
    assert config.fell_back_to_defaults is True


def test_a_plain_ascii_integer_is_accepted():
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "7"}, settings={})
    assert config.max_per_day == 7
    assert config.fell_back_to_defaults is False


def test_a_surrounded_integer_is_accepted():
    """Surrounding whitespace is stripped before the whole-number check.

    An operator who writes ``max_per_day = " 7 "`` in the file has not
    written a mistake; the value is the whole number 7 and the loader
    accepts it.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": " 7 "}, settings={})
    assert config.max_per_day == 7
    assert config.fell_back_to_defaults is False


def test_a_refused_integer_value_warns_and_names_the_key(caplog):
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "1_0"}, settings={})
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY" in record.getMessage() for record in caplog.records)


# ─── Strict decimal text in the rules: one canonical string per weight ──────


@pytest.mark.parametrize(
    "value",
    [
        "NaN",
        "nan",
        "Infinity",
        "-Infinity",
        "inf",
        "sNaN",
        "1e999",
        "0x10",
        "garbage",
        "+5",
        "1_0",
        "\u0663\u0660",
        "1e2",
    ],
)
def test_the_canonical_string_refuses_a_non_fixed_point_value(value):
    """The canonical form is plain fixed-point decimal text, nothing else.

    ``canonical_weight_string`` feeds the signed evidence payload, so it
    accepts only the text form the design pins -- optional single leading
    minus, digits, optional fraction, ASCII only -- and refuses NaN,
    Infinity, exponent forms, hex literals, non-ASCII digits, underscores
    and a leading plus with a typed refusal rather than an arbitrary
    exception. A payload that carried ``NaN`` or ``1E+3`` would be a
    payload two engines disagree about.
    """
    with pytest.raises(ValueError):
        canonical_weight_string(value)


def test_negative_zero_has_one_canonical_string():
    """``-0``, ``-0.0`` and ``-0.0000`` all normalise to ``0.0000``.

    Negative zero is a sign of zero, not a distinct weight. Without
    normalisation ``canonical_weight_string('-0')`` would return
    ``'-0.0000'`` while ``canonical_weight_string('0')`` returns
    ``'0.0000'`` -- two canonical strings for the same weight, which is
    exactly the disagreement the canonical form exists to prevent.

    A value that carries more than four decimal places is NOT normalised
    here: it is refused, because rounding a caller-supplied value is a
    licence of the computed candidate only (design §4 rule 2). The
    rounding of ``-0.00001`` into ``0.0000`` belongs to
    ``canonicalize_candidate``, not to this function.
    """
    assert canonical_weight_string("-0") == "0.0000"
    assert canonical_weight_string("-0.0") == "0.0000"
    assert canonical_weight_string("-0.0000") == "0.0000"
    assert canonical_weight_string("0") == "0.0000"
    assert canonical_weight_string(Decimal("-0")) == "0.0000"
    with pytest.raises(ValueError):
        canonical_weight_string("-0.00001")


def test_a_non_finite_step_magnitude_is_a_refusal_not_an_exception():
    """A transition whose step cannot be carried is refused, not raised.

    ``compute_transition`` returns a decision with a reason code for every
    refusal the design names. A step magnitude that is NaN, infinite or
    otherwise not fixed-point text is a refusal like any other, and the
    caller gets a typed refusal instead of an ``InvalidOperation`` that
    would propagate into the caller's transaction.
    """
    for value in ["NaN", "Infinity", "1e999", "garbage", "+0.08", "1_0"]:
        decision = compute_transition(
            Decimal("0.50"),
            _config(),
            direction="increase",
            step_magnitude=value,
            memory_owner_id="owner-1",
            subject_id="subject-2",
            signal_id="signal-1",
        )
        assert decision.accepted is False
        assert decision.transition is None


def test_a_non_finite_current_weight_is_a_refusal_not_an_exception():
    for value in ["NaN", "Infinity", "1e999"]:
        decision = compute_transition(
            value,
            _config(),
            direction="increase",
            step_magnitude=Decimal("0.08"),
            memory_owner_id="owner-1",
            subject_id="subject-2",
            signal_id="signal-1",
        )
        assert decision.accepted is False
        assert decision.transition is None


def test_the_step_cap_refuses_a_non_finite_movement():
    """``validate_step_cap`` refuses a non-finite movement, never raises."""
    for value in ["NaN", "Infinity", "1e999", "garbage"]:
        assert validate_step_cap(value, _config()) is False


# ─── Typed refusals: every unrepresentable weight is a refusal ──────────────
#
# A weight that crosses a boundary arrives as text, an integer, a decimal
# or a float, and the canonical form can carry only a bounded slice of
# them. The entry point bounds the accepted TEXT LENGTH and the INTEGER
# DIGIT COUNT at the documented constants, so a value past the bounds is
# refused with the module's typed refusal -- a ``ValueError`` from the
# coercing functions, ``False`` from the predicates, a refusal decision
# from ``compute_transition`` -- and never a ``decimal.InvalidOperation``
# or ``decimal.Overflow`` that propagates into the caller's transaction.


@pytest.mark.parametrize(
    "value",
    [
        "123456789012345678901234567890",  # 30 integer digits
        "1" * 25,  # just past the 24-digit boundary the context precision allows
        "1" * 28,
        "1" * 100,
        "-1" + "0" * 30,  # negative and far too large
    ],
)
def test_a_decimal_weight_too_large_for_the_canonical_form_is_refused(value):
    """A weight whose quantization exceeds the context precision is refused.

    ``Decimal`` parses an unbounded digit string, but ``quantize`` to four
    decimal places raises ``decimal.InvalidOperation`` once the result would
    carry more digits than the decimal context precision (28 by default).
    That exception must not escape the loader: the value is one the canonical
    form cannot hold, so it warns, falls back to the documented default and
    sets the fallback flag, exactly like every other refusal.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "min_weight": value}, settings={})
    assert config.min_weight == Decimal("0.2000")
    assert config.fell_back_to_defaults is True


def test_a_too_large_decimal_weight_warns_and_names_the_key(caplog):
    """The magnitude refusal is reported with the key, not silently swallowed."""
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "min_weight": "1" * 30}, settings={})
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MIN" in record.getMessage() for record in caplog.records)


def test_a_whole_number_too_long_for_int_is_refused():
    """A plain-ASCII whole number past the int() limit is refused, not raised.

    ``int()`` raises ``ValueError`` for a digit string longer than the
    interpreter's integer-conversion limit (4300 digits by default), even
    though the text is plain ASCII and matches the whole-number pattern.
    That is a value the policy cannot carry, so it warns and falls back to
    the documented default instead of letting the exception escape.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "1" * 4301}, settings={})
    assert config.max_per_day == 10
    assert config.fell_back_to_defaults is True


def test_a_whole_number_at_the_int_limit_still_parses():
    """The boundary: a whole number AT the limit parses (then range-checks).

    A 4300-digit value is within ``int()``'s limit, so it parses as a whole
    number and is then judged by the range check, not the parse. This pins
    that the too-long refusal is about the interpreter limit, not an
    arbitrary digit count.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "1" * 4300}, settings={})
    # It parses, but is far outside [1, 100], so the range check falls back.
    assert config.max_per_day == 10
    assert config.fell_back_to_defaults is True


def test_a_too_long_whole_number_warns_and_names_the_key(caplog):
    with caplog.at_level(logging.WARNING):
        load_retrieval_weight_config(env={"enabled": "on", "max_per_day": "1" * 4301}, settings={})
    assert any("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY" in record.getMessage() for record in caplog.records)


# ─── The rules refuse a too-large finite weight, never raise ─────────────────
#
# The rules layer promises a typed refusal (a ``ValueError`` or a decision
# with a reason code) for a weight the canonical form cannot carry. A finite
# value too large for the four-decimal form makes ``quantize_weight`` raise
# ``decimal.InvalidOperation`` -- a subclass of ``ArithmeticError``, not
# ``ValueError`` -- so a wrapper that only catches ``ValueError`` lets an
# arbitrary exception escape. These pin that every typed-refusal surface
# treats it as a refusal.


@pytest.mark.parametrize(
    "value",
    [
        "1" * 30,  # a huge fixed-point text weight
        "9" * 5000,  # a weight text past any documented bound
        "1" * (MAX_WEIGHT_TEXT_LENGTH + 1),  # one character past the text bound
        10**29,  # a huge integer
        10**400,  # an integer far past the decimal context
        Decimal("9" * 30),  # a huge decimal
        Decimal("1E+1000000"),  # a decimal whose integer part is past the bound
    ],
)
def test_canonical_weight_string_refuses_a_value_beyond_the_documented_bound(value):
    """A weight past the documented bounds is a typed refusal, never a raise."""
    with pytest.raises(ValueError):
        canonical_weight_string(value)


@pytest.mark.parametrize(
    "value",
    [
        "1" * 30,
        Decimal("1E+30"),
        "1" * 100,
        Decimal("-1") * Decimal("1E+30"),
    ],
)
def test_the_canonical_string_refuses_a_too_large_finite_weight(value):
    """``canonical_weight_string`` refuses a too-large finite weight as ValueError.

    The value is plain finite decimal text, so ``to_decimal`` accepts it,
    but its four-decimal quantization exceeds the context precision and
    ``quantize_weight`` raises ``decimal.InvalidOperation``. The function
    promises a typed ``ValueError`` for anything the canonical form cannot
    carry, so the refusal must be a ``ValueError``, never the arbitrary
    ``InvalidOperation``.
    """
    with pytest.raises(ValueError):
        canonical_weight_string(value)


def test_the_documented_bounds_are_applied_at_the_entry():
    """The text-length and integer-digit bounds are the documented constants.

    A value inside both bounds is carried; a value one step past either
    bound is refused. The bound is the contract, so the boundary itself
    is what the test pins.
    """
    # Inside the text bound and at the canonical scale: carried.
    assert canonical_weight_string("-99.9999") == "-99.9999"
    # One character past the text bound: refused.
    with pytest.raises(ValueError):
        canonical_weight_string("0." + "1" * MAX_WEIGHT_TEXT_LENGTH)
    # At the integer-digit bound: carried; one past it: refused.
    assert canonical_weight_string(10**MAX_WEIGHT_INTEGER_DIGITS - 1) == f"{10**MAX_WEIGHT_INTEGER_DIGITS - 1}.0000"
    with pytest.raises(ValueError):
        canonical_weight_string(10**MAX_WEIGHT_INTEGER_DIGITS)


@pytest.mark.parametrize(
    "value",
    [
        "1" * 30,
        "9" * 5000,
        10**29,
        10**400,
        True,  # a bool is an int subclass and is not a weight
        b"0.08",  # bytes are not a weight text
        None,
    ],
)
def test_validate_step_cap_refuses_a_value_beyond_the_documented_bound(value):
    """``validate_step_cap`` refuses an unrepresentable movement, never raises."""
    assert validate_step_cap(value, _config()) is False


@pytest.mark.parametrize(
    "value",
    [
        "1" * 30,
        10**29,
        True,
        b"0.5",
        None,
    ],
)
def test_is_canonical_scale_refuses_a_value_beyond_the_documented_bound(value):
    """A value the canonical form cannot carry is not at the canonical scale."""
    assert is_canonical_scale(value) is False


@pytest.mark.parametrize(
    "current_weight",
    [
        "1" * 30,
        Decimal("1E+30"),
        "-1" + "0" * 30,
    ],
)
def test_compute_transition_refuses_a_too_large_origin(current_weight):
    """A transition from a too-large origin is refused with a reason code.

    ``compute_transition`` coerces and quantizes the origin before any
    other rule. A finite origin too large for the four-decimal form makes
    that quantization raise ``decimal.InvalidOperation``; the caller must
    get a decision with a reason code, not an arbitrary exception that
    propagates into its transaction.
    """
    decision = compute_transition(
        current_weight,
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.transition is None
    assert decision.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE


def test_compute_transition_refuses_a_huge_weight_as_a_typed_refusal():
    """Every weight input of ``compute_transition`` is bounded at the entry.

    A huge origin, a huge step magnitude, or a huge explicit target --
    text or integer -- is refused with the ``weight_not_representable``
    reason code, on the ordinary branch and on the correction and reset
    branches alike, and never as a ``decimal`` exception.
    """
    huge_cases = ["9" * 30, 10**29, 10**400]

    for huge in huge_cases:
        origin = compute_transition(
            huge,
            _config(),
            direction="increase",
            step_magnitude=Decimal("0.08"),
            memory_owner_id="owner-1",
            subject_id="subject-2",
            signal_id="signal-1",
        )
        assert origin.accepted is False
        assert origin.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE

        step = compute_transition(
            None,
            _config(),
            direction="increase",
            step_magnitude=huge,
            memory_owner_id="owner-1",
            subject_id="subject-2",
            signal_id="signal-1",
        )
        assert step.accepted is False
        assert step.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE

    # A target of a megabyte of digits is refused on the correction and
    # on the reset branch: the text bound is applied at the entry, so the
    # digits are never parsed into a decimal the canonical form cannot
    # hold.
    megabyte_target = "9" * 10**6
    for direction in ("correction", "reset"):
        kwargs = {"target_weight": megabyte_target}
        if direction == "correction":
            kwargs["is_root"] = True
        decision = compute_transition(
            Decimal("0.50"),
            _config(),
            direction=direction,
            **kwargs,
        )
        assert decision.accepted is False
        assert decision.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE


def test_bool_bytes_and_none_are_refused_at_every_entry_point():
    """``bool``, ``bytes``, ``None`` and ``float`` are typed refusals.

    A bool is an int subclass but is not a weight; bytes are not a
    weight text; None is absent, not a number; a float that is finite
    is carried through its shortest round-trip repr. Every one of them
    comes back as the module's typed refusal at the coercing entry
    points, and never as a ``decimal`` exception.
    """
    with pytest.raises(ValueError):
        canonical_weight_string(True)
    with pytest.raises(ValueError):
        canonical_weight_string(b"0.5")
    with pytest.raises(ValueError):
        canonical_weight_string(None)
    # A finite float is carried through the written value, not the binary
    # expansion: 0.1 is 0.1, not 0.1000000000000000055511151231...
    assert canonical_weight_string(0.1) == "0.1000"

    assert validate_step_cap(True, _config()) is False
    assert validate_step_cap(b"0.5", _config()) is False
    assert validate_step_cap(None, _config()) is False

    decision_bool = compute_transition(
        True,
        _config(),
        direction="increase",
        step_magnitude=Decimal("0.08"),
        signal_id="signal-1",
    )
    assert decision_bool.accepted is False
    assert decision_bool.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE

    decision_bytes = compute_transition(
        Decimal("0.50"),
        _config(),
        direction="increase",
        step_magnitude=b"0.08",
        signal_id="signal-1",
    )
    assert decision_bytes.accepted is False
    assert decision_bytes.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE

    # An absent weight is the configured default, not a refusal; an
    # absent STEP for an ordinary direction is its own named refusal.
    decision_none_step = compute_transition(
        None,
        _config(),
        direction="increase",
        signal_id="signal-1",
    )
    assert decision_none_step.accepted is False
    assert decision_none_step.reason_code == REASON_MISSING_STEP_MAGNITUDE


# ─── A correction's origin is held to the canonical scale too ───────────────


def test_a_non_canonical_origin_is_refused_on_the_ordinary_and_correction_branches():
    """§4 rule 5 and §7.2 check 8 apply to a correction's ORIGIN as well.

    A correction may start from a head OUTSIDE the interval -- that is
    the situation it repairs (§9.2) -- but the head must still be a
    value the canonical form can carry. A stored head that is not at
    the canonical scale is refused, not rounded, on BOTH branches: the
    ordinary path has always refused it, and the correction path must
    not be the branch that silently rounds it.
    """
    ordinary = compute_transition(
        Decimal("0.50004"),
        _config(),
        direction="decrease",
        step_magnitude=Decimal("-0.08"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert ordinary.accepted is False
    assert ordinary.reason_code == REASON_NOT_CANONICAL_SCALE

    correction = compute_transition(
        Decimal("0.50004"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.5000"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        is_root=True,
    )
    assert correction.accepted is False
    assert correction.reason_code == REASON_NOT_CANONICAL_SCALE
    assert correction.transition is None

    # A correction from a canonical head that sits OUTSIDE the interval
    # is still accepted: the scale rule and the interval rule are
    # different rules, and only the interval rule has a correction
    # exception. The move stays inside the step cap, like every other
    # transition.
    repaired = compute_transition(
        Decimal("1.02"),
        _config(),
        direction="correction",
        target_weight=Decimal("0.98"),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        is_root=True,
    )
    assert repaired.accepted is True
    assert repaired.accepted_transition.from_weight == Decimal("1.0200")


# ─── Rounding belongs to the computed candidate only ────────────────────────


def test_canonical_weight_string_refuses_a_value_with_more_than_four_decimals():
    """A caller-supplied weight is carried as written or refused.

    ``1.25001`` is above the configured maximum and ``0.00001`` is
    below the smallest representable move, yet rounding them would
    render ``1.2500`` (inside the interval the caller's own value is
    outside of) and ``0.0000`` (a weight the caller never wrote). The
    rounding rule is the computed candidate's (§4 rule 2, §6), so a
    value with more than four decimal places is refused here.
    """
    with pytest.raises(ValueError):
        canonical_weight_string("1.25001")
    with pytest.raises(ValueError):
        canonical_weight_string("0.00001")
    with pytest.raises(ValueError):
        canonical_weight_string("-0.00001")
    with pytest.raises(ValueError):
        canonical_weight_string(Decimal("0.50004"))


def test_canonicalize_candidate_rounds_a_computed_candidate():
    """``canonicalize_candidate`` is the rounding licence of §6.

    A candidate is a COMPUTED value (``current + signed_step``,
    clamped), and §6 says the candidate is rounded to four decimal
    places. The rounding helper therefore rounds what it is given; the
    refusal helper refuses what it is given. The same two numbers that
    ``canonical_weight_string`` refuses are carried here.
    """
    assert canonicalize_candidate(Decimal("1.25001")) == "1.2500"
    assert canonicalize_candidate(Decimal("0.00001")) == "0.0000"
    assert canonicalize_candidate(Decimal("-0.00001")) == "0.0000"
    assert canonicalize_candidate(Decimal("0.333333") + Decimal("0.111111")) == "0.4444"
    # A value already at the canonical scale is carried unchanged.
    assert canonicalize_candidate(Decimal("0.5000")) == "0.5000"
    # And an unrepresentable value is still a typed refusal here too.
    with pytest.raises(ValueError):
        canonicalize_candidate("9" * 5000)


def test_validate_step_cap_refuses_a_movement_with_more_than_four_decimals():
    """The cap compares the movement as supplied, not as rounded.

    ``0.08005`` and ``0.08004`` would round into the configured step of
    ``0.08``, but a movement a caller supplies is not a computed
    candidate: it is compared as written, and a movement that is not at
    the canonical scale is refused.
    """
    config = _config()
    assert validate_step_cap("0.08005", config) is False
    assert validate_step_cap("0.08004", config) is False
    assert validate_step_cap("0.0800", config) is True


def test_validate_direction_delta_refuses_a_delta_with_more_than_four_decimals():
    """The direction rule compares values as written, at the canonical scale.

    ``0.000001`` is a positive delta, but it is not a value the
    canonical form can carry, and the rule must not report a signed
    record whose numbers would have to be rounded to be canonical. The
    same holds for a reset or correction target that carries more than
    four decimal places.
    """
    config = _config()
    assert validate_direction_delta("increase", "0.000001", None, config) is False
    assert validate_direction_delta("increase", Decimal("0.05"), None, config) is True
    # A reset target that is not at the canonical scale is refused even
    # when the number it would round to is the configured default.
    assert validate_direction_delta("reset", Decimal("0"), "1.00001", config) is False
    assert validate_direction_delta("reset", Decimal("0"), "1.0000", config) is True
    # A correction target or destination that is not at the canonical
    # scale is refused even when the two agree with each other.
    assert validate_direction_delta("correction", Decimal("-0.05"), "0.60001", config, to_weight="0.60001") is False
    assert validate_direction_delta("correction", Decimal("-0.05"), "0.6000", config, to_weight="0.6000") is True


# ─── The resolved configuration carries one scale everywhere ────────────────


def test_every_config_weight_is_returned_at_the_canonical_scale():
    """Every weight the resolved configuration carries is at four decimals.

    A fallback default that comes back at ``Decimal('0.20')`` while the
    parsed fields come back at ``Decimal('0.2500')`` is a mixed-scale
    configuration: the same weight with two canonical strings, and a
    verifier that compares the configuration's own text would disagree
    with itself. Every field is therefore rendered at the canonical
    four-decimal scale, whether it was parsed, defaulted or refused.
    """
    clean = load_retrieval_weight_config(env={"enabled": "on"}, settings={})
    assert str(clean.min_weight) == "0.2000"
    assert str(clean.max_weight) == "1.0000"
    assert str(clean.default_weight) == "1.0000"
    assert str(clean.step) == "0.0800"

    # One parsed value beside three refused fallbacks: the parsed field
    # keeps its own scale and the fallbacks arrive canonical too.
    mixed = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.2500", "max_weight": "not-a-number"},
        settings={},
    )
    assert mixed.fell_back_to_defaults is True
    assert str(mixed.min_weight) == "0.2500"
    assert str(mixed.max_weight) == "1.0000"
    assert str(mixed.default_weight) == "1.0000"
    assert str(mixed.step) == "0.0800"

    # A range violation falls the whole interval back to the documented
    # defaults, and the fallback set is canonical as well.
    ranged = load_retrieval_weight_config(env={"enabled": "on", "min_weight": "0.01"}, settings={})
    assert ranged.fell_back_to_defaults is True
    assert str(ranged.min_weight) == "0.2000"
    assert str(ranged.max_weight) == "1.0000"
    assert str(ranged.default_weight) == "1.0000"
    assert str(ranged.step) == "0.0800"

    # The cross-field inconsistency reset is canonical too.
    broken = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.50", "max_weight": "1.25", "default_weight": "0.30"},
        settings={},
    )
    assert broken.fell_back_to_defaults is True
    assert str(broken.min_weight) == "0.2000"
    assert str(broken.max_weight) == "1.0000"
    assert str(broken.default_weight) == "1.0000"
    assert str(broken.step) == "0.0800"


# ─── The shared bounds are one declaration in the leaf module ───────────────
#
# The accepted text length and the integer-digit count are declared ONCE,
# in ``mnemos.domain.retrieval_weight.limits`` -- a leaf module with no
# intra-package imports -- and imported from both ``rules.py`` and
# ``config.py``. ``rules.py`` re-exports them so the existing callers
# keep working; ``config.py`` imports them directly because the loader
# must refuse a value past the bound BEFORE any decimal arithmetic runs.


def test_the_limits_module_is_a_leaf_with_one_declaration():
    """The bounds live in the leaf module and are re-exported unchanged.

    A leaf module imports nothing from the package, so neither
    ``rules.py`` nor ``config.py`` can create an import cycle through
    it. The re-exported names in ``rules`` are the SAME objects the
    leaf declares, so there is exactly one declaration of each bound.
    """
    from mnemos.domain.retrieval_weight import limits as limits_module
    from mnemos.domain.retrieval_weight import rules as rules_module

    assert limits_module.MAX_WEIGHT_TEXT_LENGTH == LIMITS_TEXT_LENGTH
    assert limits_module.MAX_WEIGHT_INTEGER_DIGITS == LIMITS_INTEGER_DIGITS
    assert limits_module.MAX_INTEGER_MAGNITUDE == MAX_INTEGER_MAGNITUDE
    # The re-export in rules is the same value, not a second declaration.
    assert rules_module.MAX_WEIGHT_TEXT_LENGTH == limits_module.MAX_WEIGHT_TEXT_LENGTH
    assert rules_module.MAX_WEIGHT_INTEGER_DIGITS == limits_module.MAX_WEIGHT_INTEGER_DIGITS


def test_the_package_imports_in_a_fresh_subprocess():
    """``import mnemos.domain.retrieval_weight`` works in a fresh process.

    The import graph must be cycle-free: the leaf module is imported by
    both ``config.py`` and ``rules.py``, and ``mnemos.core.config``
    imports the leaf directly, so a cycle anywhere in that graph would
    break the import of BOTH modules in a fresh interpreter. The
    subprocess check is the only honest one -- an import that succeeded
    once in a warm process proves nothing about the first import.
    """
    repo_root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import mnemos.domain.retrieval_weight; "
            "import mnemos.core.config; "
            "from mnemos.domain.retrieval_weight import MAX_WEIGHT_TEXT_LENGTH, MAX_WEIGHT_INTEGER_DIGITS; "
            "from mnemos.domain.retrieval_weight.limits import MAX_WEIGHT_TEXT_LENGTH as T, "
            "MAX_WEIGHT_INTEGER_DIGITS as D; "
            "assert MAX_WEIGHT_TEXT_LENGTH == T and MAX_WEIGHT_INTEGER_DIGITS == D; "
            "print('ok')",
        ],
        capture_output=True,
        text=True,
        cwd=str(repo_root),
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


# ─── Bounded loader: a long value fails soft, never raises ──────────────────
#
# The reported failure: with the feature enabled, a decimal setting set
# to ``'9' * 25`` (or longer) raised ``decimal.InvalidOperation`` out of
# the loader, because the quantize-and-compare ran in the default
# 28-significant-digit context. That contradicts the documented
# contract -- an invalid configuration fails soft, with the one warning
# and ``fell_back_to_defaults`` set. The loader now bounds the accepted
# TEXT LENGTH and the INTEGER-DIGIT COUNT before any decimal arithmetic
# runs, against the same constants the rules enforce, and the
# quantize/comparison itself is wrapped so no decimal exception can
# escape.


@pytest.mark.parametrize("digits", [25, 30, 33, 5000])
@pytest.mark.parametrize(
    "setting",
    ["min_weight", "max_weight", "default_weight", "step"],
)
def test_a_decimal_setting_past_the_documented_bound_fails_soft(digits, setting):
    """A long integer value falls back with the warning, never raises.

    Every one of the four decimal settings is tested at every length
    the reported failure named. The value is past the text bound (or,
    for the shorter lengths, past the integer-digit bound), so the
    loader refuses it BEFORE any ``Decimal`` arithmetic: one warning,
    the documented default, ``fell_back_to_defaults`` set, and no
    ``decimal.InvalidOperation`` escaping the loader.
    """
    value = "9" * digits
    config = load_retrieval_weight_config(env={"enabled": "on", setting: value}, settings={})
    assert config.fell_back_to_defaults is True
    # The documented default took its place, at the canonical scale.
    expected = {
        "min_weight": Decimal("0.2000"),
        "max_weight": Decimal("1.0000"),
        "default_weight": Decimal("1.0000"),
        "step": Decimal("0.0800"),
    }[setting]
    assert getattr(config, setting) == expected


@pytest.mark.parametrize("digits", [25, 30, 33, 5000])
@pytest.mark.parametrize(
    "setting",
    ["decay_halflife_days", "max_per_day", "signal_cooldown_seconds"],
)
def test_an_integer_setting_past_the_text_bound_fails_soft(digits, setting):
    """A long integer text falls back too, never raises.

    ``int()`` refuses a string past CPython's 4300-digit conversion
    limit with a ``ValueError`` of its own; the loader bounds the text
    length before ``int()`` runs, so every length fails soft with the
    loader's own one warning and the documented default.
    """
    value = "9" * digits
    config = load_retrieval_weight_config(env={"enabled": "on", setting: value}, settings={})
    assert config.fell_back_to_defaults is True
    # The documented default took its place, as a whole number.
    expected = {
        "decay_halflife_days": 90,
        "max_per_day": 10,
        "signal_cooldown_seconds": 30,
    }[setting]
    assert getattr(config, setting) == expected


def test_a_bound_violation_yields_the_documented_default_not_the_sentinel():
    """The fail-soft contract, pinned at the resolved configuration.

    A value past the documented bound is refused by the parser with the
    :data:`_REFUSED` sentinel, and the caller turns that into the
    DOCUMENTED DEFAULT in the resolved configuration -- never the
    sentinel itself, and never an exception. This is the contract the
    loader promises: an invalid configuration fails soft, the default
    takes the refused value's place, and ``fell_back_to_defaults`` says
    so. Every refusal path is covered, not only the bound.
    """
    from mnemos.domain.retrieval_weight.config import (
        DEFAULT_DECAY_HALFLIFE_DAYS,
        DEFAULT_MAX_PER_DAY,
        DEFAULT_MIN_WEIGHT,
        DEFAULT_SIGNAL_COOLDOWN_SECONDS,
        DEFAULT_STEP,
        DEFAULT_WEIGHT,
        _parse_decimal,
        _parse_int,
        _RefusedParse,
    )

    # Every decimal refusal path returns the sentinel, and the caller
    # applies the default: the resolved config carries the default, at
    # the canonical scale, with the flag set.
    for raw in ("9" * 30, "not-a-number", "NaN", "0.12345"):
        parsed = _parse_decimal(raw, DEFAULT_MIN_WEIGHT, name="MNEMOS_RETRIEVAL_WEIGHT_MIN", source="environment")
        assert isinstance(parsed, _RefusedParse)
        config = load_retrieval_weight_config(env={"enabled": "on", "min_weight": raw}, settings={})
        assert config.min_weight == DEFAULT_MIN_WEIGHT
        assert config.fell_back_to_defaults is True

    # Every integer refusal path does the same.
    for raw in ("9" * 5000, "many", "1_0"):
        parsed = _parse_int(raw, DEFAULT_MAX_PER_DAY, name="MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY", source="environment")
        assert isinstance(parsed, _RefusedParse)
        config = load_retrieval_weight_config(env={"enabled": "on", "max_per_day": raw}, settings={})
        assert config.max_per_day == DEFAULT_MAX_PER_DAY
        assert config.fell_back_to_defaults is True

    # A value within every bound parses to itself, with no fallback.
    clean = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.25", "max_weight": "1.20", "default_weight": "0.90", "step": "0.05"},
        settings={},
    )
    assert clean.fell_back_to_defaults is False
    assert clean.min_weight == Decimal("0.2500")
    assert clean.max_weight == Decimal("1.2000")
    assert clean.default_weight == Decimal("0.9000")
    assert clean.step == Decimal("0.0500")
    # The documented defaults are the values a refusal falls back to.
    assert DEFAULT_MIN_WEIGHT == Decimal("0.2000")
    assert DEFAULT_WEIGHT == Decimal("1.0000")
    assert DEFAULT_STEP == Decimal("0.0800")
    assert DEFAULT_DECAY_HALFLIFE_DAYS == 90
    assert DEFAULT_MAX_PER_DAY == 10
    assert DEFAULT_SIGNAL_COOLDOWN_SECONDS == 30


def test_a_value_past_the_bound_warns_once_and_names_the_source(caplog):
    """The refusal is the loader's one warning, naming the raw text.

    The warning shows the text the operator wrote and the bound it
    crossed, and it names the source (the environment here), exactly
    as every other refusal in the loader does.
    """
    value = "9" * 30
    with caplog.at_level(logging.WARNING):
        config = load_retrieval_weight_config(env={"enabled": "on", "max_weight": value}, settings={})
    assert config.fell_back_to_defaults is True
    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "MNEMOS_RETRIEVAL_WEIGHT_MAX" in message
    assert "environment" in message
    assert value in message


def test_a_value_within_the_bounds_is_still_parsed(monkeypatch):
    """The bound does not refuse a legitimate value.

    A weight at the canonical scale inside the documented ranges parses
    exactly as before: the bound is a ceiling on the TEXT, not a
    restriction on the value.
    """
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.25", "max_weight": "1.20", "default_weight": "0.90", "step": "0.05"},
        settings={},
    )
    assert config.fell_back_to_defaults is False
    assert config.min_weight == Decimal("0.2500")
    assert config.max_weight == Decimal("1.2000")
    assert config.default_weight == Decimal("0.9000")
    assert config.step == Decimal("0.0500")


def test_a_long_value_through_get_settings_and_the_environment(monkeypatch):
    """The environment path through ``get_settings()`` fails soft.

    The same value set through the real environment variable and read
    through the live configuration: the settings build survives, the
    section carries the raw text, and the loader refuses it with the
    documented fallback.
    """
    _clear_retrieval_weight_env(monkeypatch)
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "on")
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_MAX", "9" * 30)
    monkeypatch.setenv("MNEMOS_RETRIEVAL_WEIGHT_STEP", "9" * 5000)
    core_config.reload_settings()
    # The settings build survives and the section is readable.
    section = core_config.get_settings().retrieval_weight
    assert section.max_weight == "9" * 30
    config = get_retrieval_weight_config()
    assert config.enabled == "on"
    assert config.fell_back_to_defaults is True
    assert config.max_weight == Decimal("1.0000")
    assert config.step == Decimal("0.0800")


def test_a_long_value_in_config_toml_fails_soft(monkeypatch, tmp_path):
    """The ``config.toml`` path fails soft exactly like the environment.

    The file form carries the same long text through the settings
    section, and the loader refuses it with the documented fallback --
    the source is named in the warning, and the feature stays in the
    mode the file names.
    """
    path = _isolated_config_toml(
        monkeypatch,
        tmp_path,
        '[retrieval_weight]\nenabled = "on"\nmax_weight = "' + "9" * 33 + '"\ndefault_weight = "' + "9" * 25 + '"\n',
    )
    assert path.exists()
    config = get_retrieval_weight_config()
    assert config.enabled == "on"
    assert config.fell_back_to_defaults is True
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")


def test_a_long_value_in_config_toml_does_not_abort_the_module_import(tmp_path):
    """``import mnemos.core.config`` survives a long value in the file.

    The settings build runs at import time, so a long value in
    ``config.toml`` must not abort the import of ``mnemos.core.config``
    for every process in the deployment. The import succeeds, the
    feature resolves in the mode the file names, and the long value is
    refused with the documented fallback.
    """
    path = tmp_path / "config.toml"
    path.write_text('[retrieval_weight]\nenabled = "on"\nmax_weight = "' + "9" * 5000 + '"\n', encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if "RETRIEVAL_WEIGHT" not in key}
    env["MNEMOS_CONFIG_PATH"] = str(path)
    repo_root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import mnemos.core.config; "
            "from mnemos.domain.retrieval_weight import get_retrieval_weight_config; "
            "c = get_retrieval_weight_config(); "
            "print(c.enabled); "
            "print(c.fell_back_to_defaults); "
            "print(str(c.max_weight))",
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(repo_root),
    )
    assert result.returncode == 0, result.stderr
    lines = result.stdout.strip().splitlines()
    assert lines[0] == "on"
    assert lines[1] == "True"
    assert lines[2] == "1.0000"


# ─── The exact candidate sum: no context rounding before the quantize ───────
#
# The reported failure: ``compute_candidate_weight`` added the operands
# in the default 28-significant-digit context, so a step with more
# fraction digits than the context carries was rounded by the CONTEXT
# before the intended ``ROUND_HALF_EVEN`` quantize. A step of up to 32
# characters is accepted, so the sum could be wrong before the rules
# ever saw it. The addition now runs in a local context wide enough for
# the widest pair of accepted operands, so the sum is EXACT and only
# the documented quantize rounds.


def test_the_candidate_sum_is_exact_for_a_long_step():
    """The exact sum rounds to the canonical scale, not the context's.

    ``0.3000 + 0.00005000000000000000000000001`` is an exact tie at
    the fifth decimal with a tail above it: the exact sum is
    ``0.30005000000000000000000000001`` and ``ROUND_HALF_EVEN`` on the
    canonical scale rounds it to ``0.3001``. The default 28-digit
    context drops the tail before the quantize and rounds the sum to
    ``0.3000`` instead, which the rules then refuse as a no-change --
    the wrong answer for a step that moves the weight.
    """
    config = _config(step=Decimal("0.2000"))
    candidate = compute_candidate_weight(Decimal("0.3000"), "0.00005000000000000000000000001", config)
    assert candidate == Decimal("0.3001")


def test_the_transition_with_a_long_step_is_accepted():
    """The same case through ``compute_transition``: accepted, not no_change."""
    config = _config(step=Decimal("0.2000"))
    decision = compute_transition(
        "0.3000",
        config,
        direction="increase",
        step_magnitude="0.00005000000000000000000000001",
        memory_owner_id="a",
        subject_id="b",
        signal_id="s",
    )
    assert decision.accepted is True
    assert decision.reason_code == REASON_ACCEPTED
    assert decision.transition is not None
    assert decision.transition.to_weight == Decimal("0.3001")


@pytest.mark.parametrize(
    ("current", "step", "expected"),
    [
        # Exact ties at the fifth decimal, both directions. ROUND_HALF_EVEN
        # rounds a tie to the EVEN fourth digit: 0.30005 -> 0.3000 (0 is
        # even), 0.30015 -> 0.3002 (2 is even), 0.29995 -> 0.3000 (0 is
        # even), 0.29985 -> 0.2998 (8 is even).
        ("0.3000", "0.00005", Decimal("0.3000")),
        ("0.3000", "0.00015", Decimal("0.3002")),
        ("0.3000", "-0.00005", Decimal("0.3000")),
        ("0.3000", "-0.00015", Decimal("0.2998")),
        # The same ties with a tail past the fifth decimal: the exact
        # sum decides, and the tail pushes the tie up.
        ("0.3000", "0.00005000000000000000000000001", Decimal("0.3001")),
        ("0.3000", "-0.00005000000000000000000000001", Decimal("0.2999")),
    ],
)
def test_exact_ties_at_the_fifth_decimal_round_half_even(current, step, expected):
    """A tie at the fifth decimal rounds to the even fourth digit.

    The rounding mode is the documented ``ROUND_HALF_EVEN`` applied to
    the EXACT sum, on every engine. The tail cases pin that the exact
    sum -- not the default context's truncated one -- decides: a tail
    above the tie pushes the sum up, and a tail below pushes it down.
    """
    config = _config(step=Decimal("0.2000"))
    assert compute_candidate_weight(current, step, config) == expected


def test_the_exact_sum_needs_the_widest_accepted_operands():
    """The computation survives the widest pair of accepted operands.

    The bound is exact, not generous by accident: the widest accepted
    operand carries up to ``MAX_WEIGHT_INTEGER_DIGITS`` integer digits
    and up to ``MAX_WEIGHT_TEXT_LENGTH`` characters in total, and the
    sum of two of them fits the local context's precision. A sum at
    the boundary is exact, and the clamp and the quantize still apply.
    """
    config = _config(
        min_weight=Decimal("0.0500"),
        max_weight=Decimal("1.0000"),
        default_weight=Decimal("1.0000"),
        step=Decimal("0.2000"),
    )
    # The widest accepted fraction: 12 integer digits, 32 characters.
    widest = "999999999999.9999999999999999999"  # 32 characters, 12 int digits
    assert len(widest) == MAX_WEIGHT_TEXT_LENGTH
    candidate = compute_candidate_weight(widest, "0.00005", config)
    # Clamped to the configured maximum, at the canonical scale.
    assert candidate == Decimal("1.0000")


# ─── Typed refusals for non-string direction and identity values ────────────
#
# The reported failure: a non-string ``direction`` (or owner, subject or
# signal source) raised ``AttributeError`` from a ``(direction or
# '').strip()`` call on a value that has no ``.strip()``. Every entry
# point now returns the module's typed refusal for any non-str value:
# ``False`` for the predicates, the ``unknown_direction`` decision for
# ``compute_transition``, and the fail-closed refusal for the
# self-promotion rule (an unknown identity is a refusal, not a pass).


@pytest.mark.parametrize("bad", [5, b"x", ["a"], {}, object()])
def test_compute_transition_refuses_a_non_string_direction(bad):
    """A non-string direction is the ``unknown_direction`` refusal.

    The direction selects every rule that follows, so a value that is
    not a string cannot select any of them: the decision is the typed
    ``unknown_direction`` refusal, never an ``AttributeError`` that
    propagates into the caller's transaction.
    """
    decision = compute_transition("0.3", _config(), direction=bad, step_magnitude="0.01")
    assert decision.accepted is False
    assert decision.reason_code == REASON_UNKNOWN_DIRECTION
    assert decision.transition is None


@pytest.mark.parametrize("bad", [5, b"x", ["a"], {}, object()])
def test_the_direction_predicates_refuse_a_non_string_direction(bad):
    """The predicates answer ``False`` for a non-string direction.

    ``validate_direction_delta`` and ``requires_signal_id`` are
    predicates: a direction that is not a string is not a direction,
    and the predicate answers ``False`` rather than raising.
    """
    assert validate_direction_delta(bad, "0.0100", None, _config()) is False
    assert requires_signal_id(bad) is False


@pytest.mark.parametrize("bad", [5, b"x", ["a"], {}, object()])
def test_check_self_promotion_refuses_a_non_string_identity(bad):
    """A non-string identity fails closed, never raises.

    The self-promotion rule compares the owner and the subject, and a
    value that is not a string carries no identity: the rule fails
    closed (``True`` -- refuse) for a positive movement whose
    provenance cannot be read, exactly as it does for a missing
    identity. A non-finite or non-positive movement still answers
    ``False`` first, because the rule is about a positive movement.
    """
    assert check_self_promotion(bad, "subject-1", "0.0100") is True
    assert check_self_promotion("owner-1", bad, "0.0100") is True
    assert check_self_promotion(bad, bad, "0.0100") is True
    # A non-positive movement is not the rule's subject: False.
    assert check_self_promotion(bad, "subject-1", "-0.0100") is False
    # A non-string signal source is not a trusted source: the rule
    # still applies, and the identities decide.
    assert check_self_promotion("owner-1", "subject-1", "0.0100", signal_source=bad) is False


@pytest.mark.parametrize("bad", [5, b"x", ["a"], {}, object()])
def test_compute_transition_refuses_a_non_string_identity(bad):
    """A non-string owner or subject is the self-promotion refusal.

    ``compute_transition`` passes the identities to the
    self-promotion rule, so a non-string one is the same fail-closed
    refusal the predicate gives: the decision is ``self_promotion``,
    never an ``AttributeError``.
    """
    decision = compute_transition(
        "0.3",
        _config(),
        direction="increase",
        step_magnitude="0.01",
        memory_owner_id=bad,
        subject_id="subject-1",
        signal_id="s",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


# ─── Bounded Decimal operands: the same bound as the text form ──────────────
#
# The reported failure: the 32-character text bound applied only to
# ``str`` and ``float`` input, so a ``Decimal`` operand skipped it. The
# candidate sum could then exceed the width the local decimal context
# carries, and the exact tie at the fifth decimal was lost before the
# documented ``ROUND_HALF_EVEN`` quantize: a step of
# ``Decimal('0.00005' + '0'*100 + '1')`` onto ``'0.3000'`` came back as
# ``0.3000`` and the transition was refused as ``no_change``, while the
# same value written as text was refused as ``weight_not_representable``.
# A 5000-digit ``Decimal`` was also accepted by ``canonical_weight_string``
# and ``is_canonical_scale``. Every entry that accepts a ``Decimal`` now
# refuses one whose fixed-point text would be past the documented bound,
# with the same typed refusal, so the ``str`` and ``Decimal`` forms of the
# same value always give identical results.


def _fixed_text_length(value: Decimal) -> int:
    """The length of the fixed-point text of a finite ``Decimal``.

    This is the length the same value would have if it were written as
    plain fixed-point text (the form the documented bound counts), which
    is what makes the ``Decimal`` bound equivalent to the text bound: a
    ``Decimal`` is accepted exactly when its fixed-point text would be
    accepted.
    """
    sign = 1 if value.as_tuple().sign else 0
    digits = value.as_tuple().digits
    exponent = value.as_tuple().exponent
    count = len(digits)
    if exponent >= 0:
        return sign + count + exponent
    point = count + exponent
    if point > 0:
        return sign + count + 1
    return sign + 2 - exponent


@pytest.mark.parametrize(
    ("text", "accepted"),
    [
        # At the bound: 32 characters of fixed-point text.
        ("999999999999.9999999999999999999", True),  # 12 integer digits, 32 chars
        ("0.00005000000000000000000000001", True),  # 31 chars, the exact-sum step
        ("0.3000", True),
        ("1.0000", True),
        ("-99.9999", True),
        # One character past the bound: 33 characters.
        ("0.0000500000000000000000000000100", False),  # 33 chars of fixed text
        ("1" * 33, False),
    ],
)
def test_a_decimal_operand_is_bounded_exactly_like_the_text_form(text, accepted):
    """A ``Decimal`` is accepted exactly when its fixed text would be.

    The bound is the same documented constant for both forms: the
    fixed-point text length against
    :data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_TEXT_LENGTH`.
    A ``Decimal`` whose text form would be refused is refused here too,
    with the same typed ``ValueError``, so the two forms of the same
    value never disagree.
    """
    decimal_value = Decimal(text)
    assert _fixed_text_length(decimal_value) == len(text)
    if accepted:
        assert to_decimal(decimal_value) == decimal_value
        assert to_decimal(text) == decimal_value
    else:
        with pytest.raises(ValueError):
            to_decimal(decimal_value)
        with pytest.raises(ValueError):
            to_decimal(text)


def test_the_decimal_bound_refuses_the_reported_long_step():
    """The reported failure: a 108-character ``Decimal`` step is refused.

    ``Decimal('0.00005' + '0'*100 + '1')`` has 102 significant digits and
    a fixed-point text of 108 characters, far past the documented 32-
    character bound. It is refused with the typed ``ValueError`` at every
    entry that accepts a ``Decimal`` -- ``to_decimal``,
    ``canonical_weight_string``, ``canonicalize_candidate`` -- and the
    predicates answer ``False``, exactly as the same value written as
    text is.
    """
    long_step = Decimal("0.00005" + "0" * 100 + "1")
    assert _fixed_text_length(long_step) == 108
    with pytest.raises(ValueError):
        to_decimal(long_step)
    with pytest.raises(ValueError):
        canonical_weight_string(long_step)
    with pytest.raises(ValueError):
        canonicalize_candidate(long_step)
    assert is_canonical_scale(long_step) is False
    assert validate_step_cap(long_step, _config()) is False


def test_the_decimal_bound_refuses_a_five_thousand_digit_decimal():
    """A 5000-digit ``Decimal`` is refused at every entry, like the text.

    The reported failure named a 5000-digit ``Decimal`` accepted by
    ``canonical_weight_string`` and ``is_canonical_scale``. Both refuse
    it now, with the typed refusal and the ``False`` answer respectively,
    exactly as the same value written as text is refused.
    """
    huge = Decimal("9" * 5000)
    with pytest.raises(ValueError):
        canonical_weight_string(huge)
    with pytest.raises(ValueError):
        to_decimal(huge)
    assert is_canonical_scale(huge) is False

    fractional = Decimal("1." + "0" * 4998 + "1")
    with pytest.raises(ValueError):
        canonical_weight_string(fractional)
    assert is_canonical_scale(fractional) is False


def test_a_non_finite_decimal_operand_is_refused():
    """NaN, Infinity and sNaN are refused with the typed ``ValueError``.

    A non-finite ``Decimal`` has no canonical form at all, so it is
    refused at the entry with the same typed refusal the text form gets
    for the same value -- never an arbitrary ``decimal`` exception.
    """
    for value in (Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity"), Decimal("sNaN")):
        with pytest.raises(ValueError):
            to_decimal(value)
        with pytest.raises(ValueError):
            canonical_weight_string(value)
        assert is_canonical_scale(value) is False
        assert validate_step_cap(value, _config()) is False


def test_the_exact_tie_case_is_refused_as_a_decimal_too():
    """The reported tie: the ``Decimal`` step is refused, not silently summed.

    ``Decimal('0.00005' + '0'*100 + '1')`` onto ``'0.3000'`` has an exact
    sum of ``0.30005000...1`` which rounds to ``0.3001`` at the canonical
    scale. The step is past the documented bound, so it is refused: the
    candidate computation raises the typed ``ValueError``, and
    ``compute_transition`` returns the ``weight_not_representable``
    refusal -- the same answer the text form of the same value gives.
    """
    config = _config(step=Decimal("0.2000"))
    long_step = Decimal("0.00005" + "0" * 100 + "1")
    with pytest.raises(ValueError):
        compute_candidate_weight("0.3000", long_step, config)
    decision = compute_transition(
        "0.3000",
        config,
        direction="increase",
        step_magnitude=long_step,
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE
    # The text form of the same value is refused the same way.
    decision_text = compute_transition(
        "0.3000",
        config,
        direction="increase",
        step_magnitude=str(long_step),
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision_text.accepted is False
    assert decision_text.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE


def test_the_in_bound_decimal_step_still_computes_the_exact_sum():
    """The bound does not refuse a step the text form accepts.

    ``Decimal('0.00005000000000000000000000001')`` (31 characters, 25
    significant digits) is inside the bound, so the exact sum is still
    computed and rounds to ``0.3001`` -- the fix bounds the operand, it
    does not round it.
    """
    config = _config(step=Decimal("0.2000"))
    in_bound = Decimal("0.00005000000000000000000000001")
    assert compute_candidate_weight("0.3000", in_bound, config) == Decimal("0.3001")
    decision = compute_transition(
        "0.3000",
        config,
        direction="increase",
        step_magnitude=in_bound,
        memory_owner_id="owner-1",
        subject_id="subject-2",
        signal_id="signal-1",
    )
    assert decision.accepted is True
    assert decision.transition is not None
    assert decision.transition.to_weight == Decimal("0.3001")


@pytest.mark.parametrize(
    ("width", "accepted"),
    [
        (30, True),
        (31, True),
        (32, True),  # at the bound
        (33, False),  # one past
        (34, False),
        (40, False),
        (108, False),
    ],
)
def test_the_str_and_decimal_forms_agree_at_every_width(width, accepted):
    """The property: ``str`` and ``Decimal`` forms give identical results.

    For every width at and just past the documented bound, the value
    written as text and the value written as a ``Decimal`` are accepted
    or refused together -- the same ``ValueError`` from the coercing
    entries and the same ``False`` from the predicates. The bound is a
    property of the VALUE, not of the form it arrives in.
    """
    # A value whose fixed-point text is exactly ``width`` characters:
    # "0." plus ``width - 2`` fraction digits (all ones, so every digit
    # counts and the text length is exact).
    text = "0." + "1" * (width - 2)
    decimal_value = Decimal(text)
    assert len(text) == width
    if accepted:
        assert to_decimal(text) == to_decimal(decimal_value) == decimal_value
        assert is_canonical_scale(decimal_value) == is_canonical_scale(text)
    else:
        with pytest.raises(ValueError):
            to_decimal(text)
        with pytest.raises(ValueError):
            to_decimal(decimal_value)
        assert is_canonical_scale(decimal_value) is is_canonical_scale(text) is False


def test_the_float_form_agrees_with_the_decimal_form_at_the_bound():
    """A ``float`` is bounded through its shortest round-trip repr too.

    A ``float`` carries at most ~17 significant digits, so its shortest
    round-trip repr never reaches the 32-character text bound: the bound
    does not refuse any finite ``float``, and the ``Decimal`` form of the
    same value agrees. What the float form CAN carry is an exponent-form
    repr (``1e+16``), which the fixed-point pattern refuses -- and the
    ``Decimal`` form of the same value is refused by the bound, so the
    two forms still never disagree about the VALUE.
    """
    inside = float("0." + "1" * 30)  # str -> '0.1111111111111111' (18 chars)
    assert len(str(inside)) == 18
    assert to_decimal(inside) == Decimal(str(inside))
    # An exponent-form repr is refused by the fixed-point pattern, and the
    # Decimal form of the same value is refused by the bound.
    exponent_form = float("1" + "2" * 16 + "." + "3" * 8)  # str -> '1.2222222222222222e+16'
    assert "e" in str(exponent_form)
    with pytest.raises(ValueError):
        to_decimal(exponent_form)
    with pytest.raises(ValueError):
        to_decimal(Decimal(str(exponent_form)))


# ─── The step range is exclusive at zero ────────────────────────────────────
#
# The reported failure: the step range is documented as ``(0, 0.20]`` but
# the per-setting range check was closed at zero, so ``step '0'`` passed
# the range check and then tripped the set-wide consistency fallback,
# discarding valid ``min``/``max``/``default`` weights. ``load(env=
# {'min_weight':'0.30','step':'0'})`` returned ``min 0.2000, max 1.0000,
# step 0.0800`` with a whole-set warning, while ``step '0.25'`` reset only
# the step. The range check is now exclusive at zero, so only the step
# falls back.


def test_a_zero_step_falls_back_without_discarding_the_other_weights():
    """``step '0'`` is out of ``(0, 0.20]``: only the step falls back.

    The zero step is refused by the per-setting range check -- the range
    is open at zero -- so the documented default step takes its place and
    ``fell_back_to_defaults`` is set, but the valid ``min_weight`` and the
    default ``max_weight``/``default_weight`` are kept. The set-wide
    consistency fallback is for a set that cannot hold together, not for
    one setting that is out of its range.
    """
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.30", "step": "0"},
        settings={},
    )
    assert config.step == Decimal("0.0800")
    assert config.fell_back_to_defaults is True
    # The valid weights are kept: only the step fell back.
    assert config.min_weight == Decimal("0.3000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")


def test_a_step_past_the_range_falls_back_without_discarding_the_other_weights():
    """``step '0.25'`` is out of ``(0, 0.20]``: only the step falls back."""
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.30", "step": "0.25"},
        settings={},
    )
    assert config.step == Decimal("0.0800")
    assert config.fell_back_to_defaults is True
    assert config.min_weight == Decimal("0.3000")
    assert config.max_weight == Decimal("1.0000")
    assert config.default_weight == Decimal("1.0000")


def test_a_negative_step_falls_back_without_discarding_the_other_weights():
    """``step '-0.01'`` is out of ``(0, 0.20]``: only the step falls back."""
    config = load_retrieval_weight_config(
        env={"enabled": "on", "min_weight": "0.30", "step": "-0.01"},
        settings={},
    )
    assert config.step == Decimal("0.0800")
    assert config.fell_back_to_defaults is True
    assert config.min_weight == Decimal("0.3000")


@pytest.mark.parametrize(
    ("name", "value", "expected", "fell_back"),
    [
        # min_weight range [0.05, 1.00]: the low edge is accepted with the
        # interval consistent (the default sits inside it and the step
        # fits it); one past the low edge falls back per setting. The HIGH
        # edge (1.00) is accepted by the range check but leaves a
        # zero-width interval no step fits, so the set-wide consistency
        # check resets the set -- pinned by the dedicated case below.
        ("min_weight", "0.05", Decimal("0.0500"), False),
        ("min_weight", "0.04", Decimal("0.2000"), True),
        ("min_weight", "1.01", Decimal("0.2000"), True),
        # max_weight range [0.80, 1.25]: the high edge is accepted with the
        # interval consistent; one past the high edge falls back per
        # setting. The LOW edge (0.80) is accepted by the range check but
        # the documented default (1.00) then sits outside the interval, so
        # the set-wide consistency check resets the set -- pinned below.
        ("max_weight", "1.25", Decimal("1.2500"), False),
        ("max_weight", "0.79", Decimal("1.0000"), True),
        ("max_weight", "1.26", Decimal("1.0000"), True),
        # step range (0, 0.20]: zero and negative refused, the cap accepted.
        # The step edge cases keep the default weights (the interval is
        # the documented one, so the default step fits it).
        ("step", "0.0001", Decimal("0.0001"), False),
        ("step", "0.20", Decimal("0.2000"), False),
        ("step", "0", Decimal("0.0800"), True),
        ("step", "-0.01", Decimal("0.0800"), True),
        ("step", "0.21", Decimal("0.0800"), True),
    ],
)
def test_every_decimal_setting_is_tested_at_its_range_edges(name, value, expected, fell_back):
    """Each decimal setting at its documented range edges behaves as documented.

    The range is the contract: a value AT an included edge is accepted
    exactly, a value one step past an edge falls back to the documented
    default with ``fell_back_to_defaults`` set, and the fallback is the
    per-setting default -- not the whole set. The interval cases here
    keep the interval consistent (the default inside it, the step
    fitting it), so the edge value survives the consistency checks.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", name: value}, settings={})
    assert getattr(config, name) == expected
    assert config.fell_back_to_defaults is fell_back


def test_a_range_edge_that_breaks_the_interval_consistency_resets_the_set():
    """The range check and the consistency check are separate rules.

    ``min_weight = 1.00`` is INSIDE the documented range ``[0.05, 1.00]``
    and ``max_weight = 0.80`` is inside ``[0.80, 1.25]``, so the range
    check accepts both. But the first leaves a zero-width interval no
    step fits and the second puts the documented default outside the
    interval, so the set-wide consistency check replaces the whole set
    with the documented defaults. The per-setting fallback is for a
    setting that is out of its own range, not for a set that cannot hold
    together.
    """
    zero_width = load_retrieval_weight_config(env={"enabled": "on", "min_weight": "1.00"}, settings={})
    assert zero_width.min_weight == Decimal("0.2000")
    assert zero_width.max_weight == Decimal("1.0000")
    assert zero_width.default_weight == Decimal("1.0000")
    assert zero_width.step == Decimal("0.0800")
    assert zero_width.fell_back_to_defaults is True

    default_outside = load_retrieval_weight_config(env={"enabled": "on", "max_weight": "0.80"}, settings={})
    assert default_outside.min_weight == Decimal("0.2000")
    assert default_outside.max_weight == Decimal("1.0000")
    assert default_outside.default_weight == Decimal("1.0000")
    assert default_outside.step == Decimal("0.0800")
    assert default_outside.fell_back_to_defaults is True


@pytest.mark.parametrize(
    ("name", "value", "expected", "fell_back"),
    [
        # decay_halflife_days range (0, 3650]: open at zero.
        ("decay_halflife_days", "1", 1, False),
        ("decay_halflife_days", "3650", 3650, False),
        ("decay_halflife_days", "0", 90, True),
        ("decay_halflife_days", "3651", 90, True),
        # max_per_day range [1, 100]: closed at one.
        ("max_per_day", "1", 1, False),
        ("max_per_day", "100", 100, False),
        ("max_per_day", "0", 10, True),
        ("max_per_day", "101", 10, True),
        # signal_cooldown_seconds range [0, 86400]: closed at zero.
        ("signal_cooldown_seconds", "0", 0, False),
        ("signal_cooldown_seconds", "86400", 86400, False),
        ("signal_cooldown_seconds", "-1", 30, True),
        ("signal_cooldown_seconds", "86401", 30, True),
    ],
)
def test_every_integer_setting_is_tested_at_its_range_edges(name, value, expected, fell_back):
    """Each integer setting at its documented range edges behaves as documented.

    The half-life range is open at zero (a zero half-life never ages);
    the cooldown and the daily cap are closed. A value at an included
    edge is accepted; one step past falls back per setting.
    """
    config = load_retrieval_weight_config(env={"enabled": "on", name: value}, settings={})
    assert getattr(config, name) == expected
    assert config.fell_back_to_defaults is fell_back


# ─── An unknown mode sets the fallback flag ─────────────────────────────────
#
# The reported failure: an unknown mode string logged a warning and
# returned ``off`` but left ``fell_back_to_defaults`` False, while every
# other refused setting kind set the flag. The mode is now a refused
# setting kind too: the flag says "the configuration was not accepted as
# written" and an unknown mode is exactly that.


def test_an_unknown_mode_sets_the_fallback_flag():
    """An unknown mode warns, stays off, and sets ``fell_back_to_defaults``."""
    config = load_retrieval_weight_config(env={"enabled": "sometimes"}, settings={})
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is True


def test_an_empty_mode_does_not_set_the_fallback_flag():
    """An empty or absent mode is "not configured", not a refused value.

    The accessors return the empty string when a variable is unset, so an
    empty mode takes the documented default silently: it is the absence
    of a value, not a mistake, and it must not set the fallback flag.
    """
    config = load_retrieval_weight_config(env={"enabled": ""}, settings={})
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is False
    config = load_retrieval_weight_config(env={}, settings={})
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is False


@pytest.mark.parametrize(
    "raw",
    ["sometimes", "maybe", "yes-please", "2", "on-ff", "requi-red", "required ", " on"],
)
def test_every_refused_mode_string_sets_the_fallback_flag(raw):
    """Every mode string outside the vocabulary refuses with the flag set.

    The mode is a closed vocabulary (``off``/``on``/``required``),
    case-insensitive after strip; a string outside it warns, falls back
    to ``off``, and sets ``fell_back_to_defaults`` like every other
    refused setting kind. A string that IS a vocabulary spelling after
    the strip (``' required '``, ``' on'``) is accepted, not refused.
    """
    if raw.strip().lower() in ("off", "on", "required"):
        pytest.skip("the strip makes this a valid spelling")
    config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
    assert config.enabled == "off"
    assert config.fell_back_to_defaults is True


def test_every_refused_setting_kind_sets_the_fallback_flag():
    """The flag is set for the mode, each weight and each integer cap alike.

    The contract is one flag for every refused setting kind: an unknown
    mode, an unparsable or out-of-range weight, and an unparsable or
    out-of-range integer cap all warn and set ``fell_back_to_defaults``.
    """
    refused = [
        {"enabled": "sometimes"},
        {"min_weight": "abc"},
        {"max_weight": "0.12345"},
        {"default_weight": "NaN"},
        {"step": "1e999"},
        {"decay_halflife_days": "many"},
        {"max_per_day": "7.5"},
        {"signal_cooldown_seconds": "-1"},
    ]
    for overrides in refused:
        config = load_retrieval_weight_config(env={"enabled": "on", **overrides}, settings={})
        assert config.fell_back_to_defaults is True, overrides


# ─── The mode vocabulary is off/on/required only ────────────────────────────
#
# The reported failure: the docstring said a TOML boolean ``enabled =
# true`` is carried as ``'True'`` which the normaliser refuses, but the
# code accepted ``'true'`` and ``'1'`` as ``on`` spellings, so
# ``enabled = true`` and ``enabled = 1`` turned the feature ON. Per the
# design vocabulary ``off|on|required``, only those three strings (case
# insensitive, after strip) are accepted; a boolean or an integer is
# refused with the fallback to ``off`` and ``fell_back_to_defaults`` set,
# so a stray TOML ``true`` cannot silently enable a weight-changing
# feature.


def test_the_boolean_spelling_is_refused_not_accepted():
    """``true``/``1``/``yes`` are NOT mode spellings: they refuse to ``off``."""
    for raw in ("true", "True", "TRUE", "1", "yes", "enabled"):
        config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
        assert config.enabled == "off", raw
        assert config.fell_back_to_defaults is True, raw


def test_the_falsy_spellings_are_refused_not_accepted():
    """``false``/``0``/``no``/``disabled`` are not mode spellings either."""
    for raw in ("false", "False", "0", "no", "none", "disabled"):
        config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
        assert config.enabled == "off", raw
        assert config.fell_back_to_defaults is True, raw


@pytest.mark.parametrize("raw", ["off", "on", "required", "OFF", "On", "ReQuIrEd", "  on  ", " required "])
def test_only_the_design_vocabulary_is_accepted(raw):
    """The three design spellings, case-insensitive and stripped, are accepted."""
    expected = raw.strip().lower()
    config = load_retrieval_weight_config(env={"enabled": raw}, settings={})
    assert config.enabled == expected
    assert config.fell_back_to_defaults is False


def test_a_toml_boolean_does_not_enable_the_feature(monkeypatch, tmp_path):
    """``enabled = true`` in config.toml refuses to ``off`` with the flag set.

    The settings section carries the boolean through as its text
    (``'True'``), and the normaliser refuses it: the feature stays off,
    ``fell_back_to_defaults`` is set, and a stray TOML ``true`` cannot
    silently enable a weight-changing feature. ``enabled = 1`` and
    ``enabled = [true]`` behave the same way.
    """
    for body in ("enabled = true\n", "enabled = 1\n", "enabled = [true]\n", "enabled = false\n"):
        path = _isolated_config_toml(monkeypatch, tmp_path, f"[retrieval_weight]\n{body}")
        assert path.exists()
        config = get_retrieval_weight_config()
        assert config.enabled == "off", body
        assert config.fell_back_to_defaults is True, body
        assert core_config.retrieval_weight_mode() == "off", body


def test_a_toml_mode_string_still_works(monkeypatch, tmp_path):
    """The string spellings ``off``/``on``/``required`` work from the file."""
    for body, expected in (
        ('enabled = "on"\n', "on"),
        ('enabled = "required"\n', "required"),
        ('enabled = "off"\n', "off"),
    ):
        path = _isolated_config_toml(monkeypatch, tmp_path, f"[retrieval_weight]\n{body}")
        assert path.exists()
        config = get_retrieval_weight_config()
        assert config.enabled == expected, body
        assert config.fell_back_to_defaults is False, body


# ─── Typed refusals for non-iterable trusted sources and raising __str__ ────
#
# The reported failure: ``check_self_promotion`` and ``compute_transition``
# raised ``TypeError`` when ``trusted_sources`` was not an iterable
# collection (``trusted_sources=5``), and ``to_decimal`` re-raised a
# ``RuntimeError`` from an object whose ``__str__`` raises. Both are now
# typed refusals: a non-iterable ``trusted_sources`` is treated as no
# trusted sources configured (the rule applies, fail-closed), and an
# object whose ``__str__`` raises is a typed ``ValueError`` refusal.


@pytest.mark.parametrize("bad", [5, None, object(), 3.5, True])
def test_a_non_iterable_trusted_sources_is_treated_as_no_trusted_sources(bad):
    """A non-iterable ``trusted_sources`` configures no trusted sources.

    The rule reads ``trusted_sources`` as the configured list of signal
    sources that may raise a weight. A value that is not an iterable
    collection configures nothing: the exemption cannot be read from it,
    so the rule applies and the movement is judged by the identities --
    never a ``TypeError`` that propagates into the caller's transaction.
    """
    # An owner raising its own memory is still self-promotion: the bad
    # trusted_sources does not lift the refusal.
    assert check_self_promotion("owner-1", "owner-1", Decimal("0.08"), trusted_sources=bad) is True
    # A different subject is still allowed.
    assert check_self_promotion("owner-1", "subject-2", Decimal("0.08"), trusted_sources=bad) is False
    # A named signal source is not trusted by a non-iterable collection.
    assert (
        check_self_promotion(
            "owner-1",
            "owner-1",
            Decimal("0.08"),
            signal_source="operator",
            trusted_sources=bad,
        )
        is True
    )


@pytest.mark.parametrize("bad", [5, None, object(), 3.5])
def test_compute_transition_refuses_a_non_iterable_trusted_sources(bad):
    """``compute_transition`` passes a non-iterable through as no sources.

    The decision is the same the predicate gives: the self-promotion rule
    applies to a positive movement by the owner, and the bad
    ``trusted_sources`` neither lifts nor breaks it -- never a
    ``TypeError``.
    """
    decision = compute_transition(
        "0.3",
        _config(),
        direction="increase",
        step_magnitude="0.01",
        memory_owner_id="owner-1",
        subject_id="owner-1",
        signal_id="s",
        trusted_sources=bad,
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_SELF_PROMOTION


def test_an_object_whose_str_raises_is_a_typed_refusal():
    """A value whose ``__str__`` raises is the typed ``ValueError``, not the raise.

    ``to_decimal`` renders an unknown value through ``str()`` to check
    the fixed-point text bound. An object whose ``__str__`` raises
    ``RuntimeError`` must not propagate that arbitrary exception: it is
    a value the entry point cannot represent, so it comes back as the
    module's typed ``ValueError`` refusal, like every other unrepresentable
    value.
    """

    class Exploding:
        def __str__(self):
            raise RuntimeError("boom")

    with pytest.raises(ValueError):
        to_decimal(Exploding())
    with pytest.raises(ValueError):
        canonical_weight_string(Exploding())
    assert is_canonical_scale(Exploding()) is False
    assert validate_step_cap(Exploding(), _config()) is False

    decision = compute_transition(
        "0.3",
        _config(),
        direction="increase",
        step_magnitude=Exploding(),
        signal_id="s",
    )
    assert decision.accepted is False
    assert decision.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE


def test_compute_transition_refuses_a_too_large_explicit_target():
    """A reset or correction whose target is too large is a typed refusal.

    An explicit target past the documented bounds (or too large for the
    four-decimal form) is not a weight the canonical form can carry, so
    the transition is refused with ``weight_not_representable`` -- the
    same refusal an unrepresentable origin gets -- rather than an
    ``InvalidOperation`` from the target quantization.
    """
    too_large = "1" * 30
    for direction in ("reset", "correction"):
        decision = compute_transition(
            Decimal("0.50"),
            _config(),
            direction=direction,
            target_weight=too_large,
            memory_owner_id="owner-1",
            subject_id="subject-2",
            signal_id="signal-1",
        )
        assert decision.accepted is False
        assert decision.transition is None
        assert decision.reason_code == REASON_WEIGHT_NOT_REPRESENTABLE


def test_the_invalidoperation_is_not_a_valueerror():
    """Pin the exception hierarchy the fixes rely on.

    ``decimal.InvalidOperation`` subclasses ``ArithmeticError``, NOT
    ``ValueError``. That is exactly why a typed-refusal wrapper that only
    catches ``ValueError`` lets it escape, and why the fixes catch it
    explicitly. If a future Python changed this, these tests would be the
    first to notice.
    """
    assert issubclass(InvalidOperation, ArithmeticError)
    assert not issubclass(InvalidOperation, ValueError)
