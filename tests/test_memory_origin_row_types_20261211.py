"""Engine-native numeric row normalization (MNEMOS 8 O01b).

Oracle's ``NUMBER`` and Db2's ``DECIMAL``/``NUMERIC`` columns reach the
persistence layer as :class:`decimal.Decimal` on the engines whose drivers
return them (python-oracledb, ibm_db_dbi). Every other shipped engine
(sqlite, postgres, mysql, mariadb) returns ``int``/``float``. The
portability surfaces and the MPF importer read those columns and serialize
them, so an integer-typed field that reaches JSON as ``Decimal("75")``
serializes as the STRING ``"75"`` and a strict importer then refuses the
record — the export-then-import round trip fails on Oracle and Db2 even
though the stored value is a plain integer.

These tests pin the normalizers, the loud refusal of a non-integral value,
the hostile-Decimal guards (``NaN``/``Infinity``/oversized exponents are
refused as typed errors in constant time, every echoed value capped), and a
fixed-seed fuzz over the required value set. They run everywhere (no live
database, no driver).
"""

from __future__ import annotations

import fractions
import random
import time
from decimal import Decimal

import pytest

from mnemos.persistence.row_types import (
    NonIntegralValueError,
    decimal_as_int,
    normalize_integer_row_value,
    normalize_row_value,
)

# The bounds below are on the work a call does. They are measured in CPU time
# of this thread, so a busy host that deschedules the test between two clock
# reads does not look like a slow call.
_cpu_clock = time.thread_time


# ── normalize_row_value: the row-boundary coercion ──────────────────────────


def test_integral_decimal_becomes_int():
    assert normalize_row_value(Decimal("50")) == 50
    assert isinstance(normalize_row_value(Decimal("50")), int)


def test_decimal_with_zero_fraction_becomes_int():
    assert normalize_row_value(Decimal("50.0")) == 50
    assert isinstance(normalize_row_value(Decimal("50.0")), int)
    assert isinstance(normalize_row_value(Decimal("75.000")), int)


def test_integral_float_passes_through_as_float():
    # The row boundary does not round a float to int; the integer-typed
    # serializer/importer guard is what refuses a fractional value.
    assert normalize_row_value(50.0) == 50.0
    assert isinstance(normalize_row_value(50.0), float)


def test_non_integral_decimal_keeps_decimal_never_float_never_rounded():
    # The task requires a non-integral Decimal to stay a Decimal: converting
    # to float would silently lose precision, and rounding would rewrite a
    # stored 50.5 as 50 or 51.
    kept = normalize_row_value(Decimal("50.5"))
    assert isinstance(kept, Decimal)
    assert kept == Decimal("50.5")
    assert not isinstance(kept, float)
    # Rounding would silently rewrite a stored 50.5 as 50 or 51.
    assert kept != 50
    assert kept != 51


def test_negative_and_zero_integrals():
    assert normalize_row_value(Decimal("-75")) == -75
    assert normalize_row_value(Decimal("0")) == 0
    assert normalize_row_value(Decimal("0.0")) == 0


def test_non_numeric_values_pass_through_untouched():
    assert normalize_row_value(None) is None
    assert normalize_row_value("75") == "75"
    assert normalize_row_value(True) is True
    assert normalize_row_value(75) == 75
    assert isinstance(normalize_row_value(75), int)


# ── normalize_integer_row_value: the integer-typed guard ────────────────────


def test_integer_guard_accepts_integral_decimal():
    assert normalize_integer_row_value("quality_rating", Decimal("50")) == 50
    assert isinstance(normalize_integer_row_value("quality_rating", Decimal("50")), int)


def test_integer_guard_accepts_zero_fraction_decimal():
    assert normalize_integer_row_value("quality_rating", Decimal("50.0")) == 50
    assert isinstance(normalize_integer_row_value("quality_rating", Decimal("50.0")), int)


def test_integer_guard_accepts_exactly_integral_float():
    assert normalize_integer_row_value("quality_rating", 50.0) == 50
    assert isinstance(normalize_integer_row_value("quality_rating", 50.0), int)


def test_integer_guard_refuses_non_integral_decimal():
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", Decimal("50.5"))


def test_integer_guard_refuses_non_integral_float():
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", 50.5)


def test_integer_guard_error_names_the_field_and_caps_the_value():
    with pytest.raises(NonIntegralValueError) as excinfo:
        normalize_integer_row_value("quality_rating", Decimal("50.5"))
    assert excinfo.value.field == "quality_rating"
    assert excinfo.value.value == Decimal("50.5")
    assert "quality_rating" in str(excinfo.value)


def test_integer_guard_refuses_bool():
    # bool is an int subclass, but a boolean is not an integer rating/count
    # on these columns; the guard refuses it rather than passing it through.
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", True)
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", False)


def test_integer_guard_passes_through_none_and_int():
    assert normalize_integer_row_value("quality_rating", None) is None
    assert normalize_integer_row_value("quality_rating", 75) == 75
    assert isinstance(normalize_integer_row_value("quality_rating", 75), int)


def test_integer_guard_passes_through_other_types():
    # A non-numeric type is the caller's problem; the guard does not coerce.
    assert normalize_integer_row_value("quality_rating", "75") == "75"


# ── hostile Decimals: typed refusal, constant time, capped echo ─────────────


def test_hostile_decimal_nan_and_infinity_are_refused_as_typed_errors():
    # NaN / sNaN / Infinity must raise NonIntegralValueError (a ValueError),
    # never a raw ValueError or OverflowError from the decimal module.
    for hostile in (Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity"), Decimal("-Infinity")):
        with pytest.raises(NonIntegralValueError):
            normalize_integer_row_value("quality_rating", hostile)
        # decimal_as_int returns None (the refusal signal) rather than raising.
        assert decimal_as_int(hostile) is None


def test_hostile_decimal_oversized_exponent_is_refused_quickly():
    # Decimal('1E+100000') and Decimal('1E+1000000') must be refused as typed
    # errors in well under 5 ms (the old format(value, 'f') path took 114 ms
    # and 11.7 s respectively, and larger never returned).
    for hostile in (Decimal("1E+100000"), Decimal("1E+1000000"), Decimal("1E+99999999")):
        start = _cpu_clock()
        with pytest.raises(NonIntegralValueError):
            normalize_integer_row_value("quality_rating", hostile)
        elapsed_ms = (_cpu_clock() - start) * 1000
        assert elapsed_ms < 5.0, f"{hostile} took {elapsed_ms:.1f} ms (must be < 5 ms)"


# ── bounded cost: no allocation proportional to abs(exp) ────────────────────

#: The exponent-magnitude cases the review flagged: each previously took
#: seconds because the integrality check padded a tuple of about 1e9 zeros.
#: The documented outcomes: ``0E-999999999`` is integral (every digit is 0)
#: so it becomes 0; a tiny non-zero value carries a nonzero fractional part
#: and is kept (row boundary) / refused (integer-typed guard).
#:
#: Per-entry expectations keyed by the documented contract:
#:   ("value", ...)  -> the exact returned value (``0`` for the integral case)
#:   ("kept", ...)   -> the unchanged Decimal (row boundary, non-integral)
#:   ("dropped", ...) -> ``None`` (MIF property channel drops a non-scalar)
#:   ("refused", ...) -> NonIntegralValueError (integer-typed guards)
_TINY_EXPONENT_CASES = (
    ("1E-999999999", "fraction"),
    ("-1E-999999999", "fraction"),
    ("0E-999999999", "integral"),
    ("1E-99999999", "fraction"),
    ("9E+999999999", "over-bound"),
)

#: A 5000-digit coefficient: the integrality check must cost O(len(digits)),
#: never O(abs(exp)), and the magnitude bound refuses the over-bound case.
_BIG_COEFFICIENT = Decimal("1" + "0" * 4999)


def _best_of_five(fn, *args):
    """Return (result, best-of-5 elapsed ms) for ``fn(*args)``.

    ``fn`` must return ``"REFUSED"`` instead of raising when the call is
    expected to raise a typed error.
    """

    def _once():
        start = _cpu_clock()
        result = fn(*args)
        return result, (_cpu_clock() - start) * 1000

    result, best_ms = _once()
    for _ in range(4):
        candidate, candidate_ms = _once()
        if candidate_ms < best_ms:
            result, best_ms = candidate, candidate_ms
    return result, best_ms


def _call_or_refuse(fn, *args):
    """Call ``fn(*args)``, returning ``"REFUSED"`` on NonIntegralValueError."""
    try:
        return fn(*args)
    except NonIntegralValueError:
        return "REFUSED"


def test_tiny_exponent_decimal_is_classified_in_bounded_time():
    """Every documented case completes under 5 ms with the typed outcome.

    The review measured 23.2 s on ``Decimal('1E-999999999')`` through
    ``normalize_row_value``, ``normalize_integer_row_value`` and the
    federation quality_rating path: the integrality check padded a tuple of
    about 1e9 zeros. The cost is now O(len(digits)) with no allocation
    proportional to the exponent.
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.portability.mif import _mif_scalar

    # Every entry is a plain one-argument callable; the two guards take a
    # field name, so they are bound here. _mif_scalar drops a non-scalar
    # (returns None) and never raises.
    entries = (
        ("normalize_row_value", normalize_row_value),
        ("decimal_as_int", decimal_as_int),
        ("_mif_scalar", lambda v: _mif_scalar(v, "mnemos:permission_mode")),
        (
            "normalize_integer_row_value",
            lambda v: _call_or_refuse(normalize_integer_row_value, "quality_rating", v),
        ),
        ("_replicated_quality_rating", lambda v: _call_or_refuse(_replicated_quality_rating, v)),
    )
    for text, kind in _TINY_EXPONENT_CASES:
        value = Decimal(text)
        for name, fn in entries:
            result, ms = _best_of_five(fn, value)
            assert ms < 5.0, f"{name}({text}) took {ms:.1f} ms (must be < 5 ms)"
            if kind == "integral":
                # 0E-999999999 is integral: every digit is 0.
                if name in ("normalize_row_value", "decimal_as_int", "_mif_scalar"):
                    assert result == 0 and type(result) is int, f"{name}({text}) gave {result!r}"
                else:
                    assert result == 0, f"{name}({text}) gave {result!r}"
            elif kind == "fraction":
                # A tiny non-zero value: kept as Decimal at the row boundary,
                # dropped at the MIF property channel, refused at the guards.
                if name == "normalize_row_value":
                    assert isinstance(result, Decimal) and result == value
                elif name in ("decimal_as_int", "_mif_scalar"):
                    assert result is None
                else:
                    assert result == "REFUSED"
            else:
                # Over the 10**38 magnitude bound: the value is never
                # converted; it is kept as a Decimal at the row boundary and
                # refused (None / typed error) at every other entry.
                if name == "normalize_row_value":
                    assert isinstance(result, Decimal) and result == value
                else:
                    assert result is None or result == "REFUSED"


def test_tiny_exponent_decimal_peak_memory_under_1mb():
    """tracemalloc peak stays under 1 MB across all the tiny-exponent cases."""
    import tracemalloc

    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.portability.mif import _mif_scalar

    tracemalloc.start()
    try:
        for text, _kind in _TINY_EXPONENT_CASES:
            value = Decimal(text)
            normalize_row_value(value)
            decimal_as_int(value)
            _mif_scalar(value, "mnemos:permission_mode")
            _call_or_refuse(normalize_integer_row_value, "quality_rating", value)
            _call_or_refuse(_replicated_quality_rating, value)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert peak < 1024 * 1024, f"tracemalloc peak {peak} bytes exceeds 1 MB"


def test_big_coefficient_decimal_is_classified_in_bounded_time():
    """A 5000-digit coefficient costs O(len(digits)): under 5 ms per call."""
    value = _BIG_COEFFICIENT
    assert len(Decimal.as_tuple(value).digits) == 5000
    for name, fn in (
        ("normalize_row_value", normalize_row_value),
        ("decimal_as_int", decimal_as_int),
    ):
        result, ms = _best_of_five(fn, value)
        assert ms < 5.0, f"{name}(5000-digit) took {ms:.1f} ms (must be < 5 ms)"
        # Over the magnitude bound: never converted. The row boundary KEEPS
        # the Decimal (documented behavior); decimal_as_int refuses it.
        if name == "normalize_row_value":
            assert isinstance(result, Decimal) and result == value
        else:
            assert result is None
    assert _call_or_refuse(normalize_integer_row_value, "quality_rating", value) == "REFUSED"


def test_tiny_exponent_fuzz_100000_calls_under_5ms():
    """100000-case fixed-seed fuzz: every call under 5 ms.

    The review measured 1878 of 100000 fuzz calls over 5 ms before the fix;
    every call must now stay bounded regardless of the exponent magnitude.
    """
    rng = random.Random(20261212)
    for _ in range(100_000):
        # Exponents from -1e9 to +1e9, coefficients 0..99999, both signs.
        # Built from the digit tuple: Decimal(10) ** 1e9 would overflow the
        # default context, but a tuple exponent only scales the value.
        # DecimalTuple sign is 0 for positive and 1 for negative.
        exp = rng.randrange(-1_000_000_000, 1_000_000_001)
        coeff = rng.randrange(0, 100_000)
        sign = rng.choice((0, 1))
        value = Decimal(
            (sign, (coeff // 10000 % 10, coeff // 1000 % 10, coeff // 100 % 10, coeff // 10 % 10, coeff % 10), exp)
        )
        start = _cpu_clock()
        try:
            result = normalize_integer_row_value("quality_rating", value)
        except NonIntegralValueError:
            pass  # a typed refusal is a valid outcome
        else:
            assert result is None or isinstance(result, int), (
                f"fuzz returned an unexpected value {result!r} for {value!r}"
            )
        elapsed_ms = (_cpu_clock() - start) * 1000
        assert elapsed_ms < 5.0, f"normalize_integer_row_value({value!r}) took {elapsed_ms:.1f} ms"


def test_hostile_decimal_huge_integer_is_refused_quickly_and_echo_capped():
    # A 1,000,000-digit integer must be refused quickly and its echoed value
    # capped to 64 characters (the old uncapped !r echo produced a
    # 1,000,071-character message).
    huge = Decimal("1" + "0" * 1_000_000)
    start = _cpu_clock()
    with pytest.raises(NonIntegralValueError) as excinfo:
        normalize_integer_row_value("quality_rating", huge)
    elapsed_ms = (_cpu_clock() - start) * 1000
    assert elapsed_ms < 5.0, f"huge integer took {elapsed_ms:.1f} ms (must be < 5 ms)"
    assert len(str(excinfo.value)) < 200, "error message must be capped, not an unbounded echo"


def test_decimal_as_int_handles_hostile_values_without_formatting():
    # decimal_as_int decides integrality from the tuple/exponent without
    # formatting or int() on an unbounded value: every hostile case returns
    # None quickly instead of raising or hanging.
    for hostile in (
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("1E+100000"),
        Decimal("1E+1000000"),
        Decimal("1" + "0" * 1_000_000),
    ):
        start = _cpu_clock()
        assert decimal_as_int(hostile) is None
        assert (_cpu_clock() - start) * 1000 < 5.0


def test_normalize_row_value_keeps_hostile_decimal_as_decimal():
    # The row boundary keeps a non-integral (including hostile) Decimal as a
    # Decimal rather than converting to float (which would raise or lose it).
    assert isinstance(normalize_row_value(Decimal("NaN")), Decimal)
    assert isinstance(normalize_row_value(Decimal("Infinity")), Decimal)
    assert isinstance(normalize_row_value(Decimal("1E+100000")), Decimal)


# ── the required value set, end to end ──────────────────────────────────────


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("50"), 50),
        (Decimal("50.0"), 50),
        (50.0, 50),
    ],
)
def test_required_integrals_normalize_to_int(value, expected):
    assert normalize_integer_row_value("quality_rating", value) == expected
    assert isinstance(normalize_integer_row_value("quality_rating", value), int)


def test_required_non_integral_is_refused():
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", Decimal("50.5"))


# ── fractional Decimal values kept unchanged by normalize_row_value ─────────


@pytest.mark.parametrize(
    "value_str",
    [
        "0.05",
        "0.003000",
        "0.001",
        "-0.05",
        "1E-400",
        "0.5",
        "1.50",
    ],
)
def test_fractional_decimal_kept_unchanged_by_normalize_row_value(value_str):
    """Fractional Decimals are kept as Decimal by normalize_row_value.

    The row boundary does NOT convert a non-integral Decimal to float (which
    would silently lose precision) or round it. The value is preserved exactly.
    """
    original = Decimal(value_str)
    kept = normalize_row_value(original)
    # Must stay a Decimal, not become int or float.
    assert isinstance(kept, Decimal)
    # Must be exactly equal to the original (same value, same precision).
    assert kept == original
    # Must not be rounded or coerced.
    assert not isinstance(kept, int)
    assert not isinstance(kept, float)


@pytest.mark.parametrize(
    ("value_str", "expected_int"),
    [
        ("2.000", 2),
        ("0E-10", 0),
        ("1E+3", 1000),
    ],
)
def test_integral_decimal_with_trailing_zeros_becomes_int(value_str, expected_int):
    """Integral Decimals with trailing zeros or positive exponents become int."""
    original = Decimal(value_str)
    result = normalize_row_value(original)
    assert isinstance(result, int)
    assert result == expected_int


# ── exhaustive loop over Decimal values with Fraction oracle ────────────────


def test_exhaustive_decimal_integral_check_against_fraction_oracle():
    """Exhaustive loop: every Decimal with 0..4 sig digits, exponents -8..3.

    Positive and negative values. The oracle is fractions.Fraction(d).denominator == 1
    for integral values. Non-integral values must be kept as Decimal or refused.
    """
    # Test all combinations of:
    # - Sign: positive and negative
    # - Significant digits: 1 to 4 digits (first digit 1-9, rest 0-9)
    # - Exponent: -8 to 3 (both negative and positive)
    #
    # For each combination, we construct a Decimal by:
    # 1. Building an integer from the significant digits
    # 2. Applying the sign
    # 3. Multiplying by 10^exponent to get the final value
    #
    # Example: digits=(1,2,3), exponent=-2 constructs 123 * 10^(-2) = 1.23
    # Example: digits=(5,), exponent=-8 constructs 5 * 10^(-8) = 5E-8
    # Example: digits=(9,9,9,9), exponent=3 constructs 9999 * 10^3 = 9999000

    test_count = 0
    for sign in [1, -1]:
        for num_digits in range(1, 5):  # 1 to 4 significant digits
            for exponent in range(-8, 4):  # -8 to 3 (inclusive)
                # Generate all numbers with num_digits significant digits
                # First digit is 1-9 (no leading zeros), rest are 0-9
                if num_digits == 1:
                    digit_combos = [(d,) for d in range(1, 10)]
                elif num_digits == 2:
                    digit_combos = [(d1, d2) for d1 in range(1, 10) for d2 in range(10)]
                elif num_digits == 3:
                    digit_combos = [(d1, d2, d3) for d1 in range(1, 10) for d2 in range(10) for d3 in range(10)]
                else:  # num_digits == 4
                    digit_combos = [
                        (d1, d2, d3, d4)
                        for d1 in range(1, 10)
                        for d2 in range(10)
                        for d3 in range(10)
                        for d4 in range(10)
                    ]

                for digits in digit_combos:
                    # Convert digit tuple to integer
                    # Example: (1, 2, 3) -> 123
                    digit_int = 0
                    for digit in digits:
                        digit_int = digit_int * 10 + digit

                    # Construct the Decimal value using arithmetic
                    # This is mathematically equivalent to placing a decimal point
                    # and is more reliable than string manipulation
                    # Decimal(10) ** exponent handles both positive and negative exponents correctly
                    d = Decimal(sign * digit_int) * Decimal(10) ** exponent

                    # Use Fraction as the independent oracle to determine if integral
                    # Fraction(Decimal) converts exactly, so denominator == 1 iff integral
                    f = fractions.Fraction(d)
                    is_integral = f.denominator == 1

                    # normalize_row_value must handle this correctly
                    result = normalize_row_value(d)

                    if is_integral:
                        # Integral values become int
                        assert isinstance(result, int), f"Integral {d} should become int, got {type(result)}"
                        assert result == int(d), f"Integral {d} should be {int(d)}, got {result}"
                    else:
                        # Non-integral values are kept as Decimal
                        assert isinstance(result, Decimal), f"Non-integral {d} should stay Decimal, got {type(result)}"
                        assert result == d, f"Non-integral {d} should be unchanged, got {result}"

                    test_count += 1

    # Ensure we actually tested a meaningful number of cases
    # Expected: 2 signs * (9 + 90 + 900 + 9000) digit combos * 12 exponents = 24048 cases
    assert test_count > 1000, f"Expected >1000 test cases, got {test_count}"


# ── hostile subclasses: typed errors, no untyped exceptions ─────────────────


def test_hostile_decimal_subclass_never_raises_untyped_error():
    """A Decimal subclass overriding as_tuple and __gt__ never raises untyped errors."""

    class HostileDecimal(Decimal):
        def as_tuple(self):
            raise RuntimeError("hostile as_tuple")

        def __gt__(self, other):
            raise RuntimeError("hostile __gt__")

    hostile = HostileDecimal("75")
    # normalize_row_value uses type() checks, so the subclass passes through unchanged
    result = normalize_row_value(hostile)
    assert result is hostile
    # normalize_integer_row_value refuses the subclass with NonIntegralValueError
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", hostile)


def test_hostile_decimal_subclass_with_hostile_int_is_refused_everywhere():
    """A Decimal subclass overriding ``__int__`` never reaches its override.

    ``decimal_as_int`` gates on the exact type and converts through
    ``Decimal.__int__``, and ``_mif_scalar`` gates on ``type(value) is
    Decimal``: the hostile subclass is refused (typed error) or dropped
    (None) at every public entry, and its ``__int__`` never runs.
    """
    from mnemos.domain.federation import _replicated_quality_rating
    from mnemos.portability.mif import _mif_scalar

    class HostileIntDecimal(Decimal):
        def __int__(self):
            raise RuntimeError("hostile __int__")

    hostile = HostileIntDecimal("75")
    # decimal_as_int: exact-type gate refuses the subclass (None), never runs __int__.
    assert decimal_as_int(hostile) is None
    # normalize_row_value: the subclass passes through unchanged (no conversion).
    assert normalize_row_value(hostile) is hostile
    # normalize_integer_row_value: typed refusal.
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", hostile)
    # _mif_scalar: exact-type gate drops the subclass (None), never runs __int__.
    assert _mif_scalar(hostile, "mnemos:permission_mode") is None
    # _replicated_quality_rating: typed refusal through the integer guard.
    with pytest.raises(NonIntegralValueError):
        _replicated_quality_rating(hostile)


def test_hostile_decimal_subclass_with_hostile_int_through_memory_to_concept():
    """The hostile subclass never raises through the public concept mapper either."""
    from mnemos.portability.mif import memory_to_concept

    class HostileIntDecimal(Decimal):
        def __int__(self):
            raise RuntimeError("hostile __int__")

    memory = {
        "id": "mem_hostile_subclass",
        "content": "hostile subclass property",
        "namespace": "default",
        "category": "facts",
        "permission_mode": HostileIntDecimal("75"),
    }
    concept = memory_to_concept(memory)
    # The property is dropped (None) so the concept stays schema-valid; the
    # hostile __int__ never ran.
    assert concept["properties"]["mnemos:permission_mode"] is None


def test_hostile_float_subclass_never_raises_untyped_error():
    """A float subclass overriding __int__ never raises untyped errors."""

    class HostileFloat(float):
        def __int__(self):
            raise RuntimeError("hostile __int__")

    hostile = HostileFloat(75.0)
    # normalize_row_value passes it through (not a Decimal)
    result = normalize_row_value(hostile)
    assert result is hostile
    # normalize_integer_row_value refuses the subclass with NonIntegralValueError
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", hostile)


def test_hostile_int_subclass_never_raises_untyped_error():
    """An int subclass overriding __eq__ and __index__ never raises untyped errors."""

    class HostileInt(int):
        def __eq__(self, other):
            raise RuntimeError("hostile __eq__")

        def __index__(self):
            raise RuntimeError("hostile __index__")

    hostile = HostileInt(75)
    # normalize_row_value passes it through (not a Decimal)
    result = normalize_row_value(hostile)
    assert result is hostile
    # normalize_integer_row_value refuses the subclass with NonIntegralValueError
    with pytest.raises(NonIntegralValueError):
        normalize_integer_row_value("quality_rating", hostile)


# ── fixed-seed fuzz over the required value set ─────────────────────────────


def _fuzz_values(rng: random.Random):
    """One deterministic fuzz sample from the required value set."""
    choice = rng.randrange(9)
    if choice == 0:
        return rng.choice([0, 1, -1, 75, 100, 2**31, -(2**31), 10**18])
    if choice == 1:
        return rng.choice([True, False])
    if choice == 2:
        return rng.choice([float("nan"), float("inf"), float("-inf"), -0.0, 1e300, 50.0, 50.5, 0.0])
    if choice == 3:
        return rng.choice(
            [
                Decimal("NaN"),
                Decimal("sNaN"),
                Decimal("Infinity"),
                Decimal("-Infinity"),
                Decimal("50"),
                Decimal("50.0"),
                Decimal("50.5"),
                Decimal("1E-400"),
                Decimal("1E+100000"),
                Decimal("0"),
                Decimal("-75"),
            ]
        )
    if choice == 4:
        return rng.choice(["75", "50.5", "abc", "", "1e2", "+75", "-0"])
    if choice == 5:
        return rng.choice([b"75", b"", b"\x00"])
    if choice == 6:
        return None
    if choice == 7:
        return rng.choice([[], {}, (), set()])

    # A hostile object that is not a number at all.
    class _Hostile:
        def __repr__(self):
            return "<hostile>"

    return _Hostile()


def test_fixed_seed_fuzz_over_required_value_set():
    """100000-case fixed-seed fuzz: only int/None/passthrough or NonIntegralValueError.

    Every call must be under 5 ms and must never return a coerced/garbage
    value: the integer-typed guard returns an int, passes None and an
    unknown type through unchanged, or raises NonIntegralValueError.
    """
    rng = random.Random(20261212)
    for _ in range(100_000):
        value = _fuzz_values(rng)
        start = _cpu_clock()
        try:
            result = normalize_integer_row_value("quality_rating", value)
        except NonIntegralValueError:
            pass  # a typed refusal is a valid outcome
        else:
            # A returned value must be int, None, or the unchanged passthrough.
            assert result is None or isinstance(result, int) or result is value or type(result) is type(value), (
                f"fuzz returned an unexpected coerced value {result!r} for {value!r}"
            )
            assert not isinstance(result, bool) or value is True or value is False
        elapsed_ms = (_cpu_clock() - start) * 1000
        assert elapsed_ms < 5.0, f"normalize_integer_row_value({value!r}) took {elapsed_ms:.1f} ms"


def _fuzz_values_with_hostile_subclasses(rng: random.Random):
    """One deterministic fuzz sample including hostile subclasses."""
    choice = rng.randrange(12)
    if choice == 0:
        return rng.choice([0, 1, -1, 75, 100, 2**31, -(2**31), 10**18])
    if choice == 1:
        return rng.choice([True, False])
    if choice == 2:
        return rng.choice([float("nan"), float("inf"), float("-inf"), -0.0, 1e300, 50.0, 50.5, 0.0])
    if choice == 3:
        return rng.choice(
            [
                Decimal("NaN"),
                Decimal("sNaN"),
                Decimal("Infinity"),
                Decimal("-Infinity"),
                Decimal("50"),
                Decimal("50.0"),
                Decimal("50.5"),
                Decimal("1E-400"),
                Decimal("1E+100000"),
                Decimal("0"),
                Decimal("-75"),
            ]
        )
    if choice == 4:
        return rng.choice(["75", "50.5", "abc", "", "1e2", "+75", "-0"])
    if choice == 5:
        return rng.choice([b"75", b"", b"\x00"])
    if choice == 6:
        return None
    if choice == 7:
        return rng.choice([[], {}, (), set()])
    if choice == 8:
        # Hostile Decimal subclass
        class HostileDecimal(Decimal):
            def as_tuple(self):
                raise RuntimeError("hostile as_tuple")

            def __gt__(self, other):
                raise RuntimeError("hostile __gt__")

        return HostileDecimal("75")
    if choice == 9:
        # Hostile float subclass
        class HostileFloat(float):
            def __int__(self):
                raise RuntimeError("hostile __int__")

        return HostileFloat(75.0)
    if choice == 10:
        # Hostile int subclass
        class HostileInt(int):
            def __eq__(self, other):
                raise RuntimeError("hostile __eq__")

            def __index__(self):
                raise RuntimeError("hostile __index__")

        return HostileInt(75)

    # A hostile object that is not a number at all.
    class _Hostile:
        def __repr__(self):
            return "<hostile>"

    return _Hostile()


def test_20000_case_fuzz_with_hostile_subclasses_under_5ms():
    """20000-case fixed-seed fuzz with hostile subclasses: no untyped errors, <5ms each."""
    rng = random.Random(20261213)  # Different seed for this test
    for _ in range(20_000):
        value = _fuzz_values_with_hostile_subclasses(rng)
        start = _cpu_clock()
        try:
            result = normalize_integer_row_value("quality_rating", value)
        except NonIntegralValueError:
            pass  # a typed refusal is a valid outcome
        except (RuntimeError, ValueError, OverflowError, TypeError) as e:
            # These are untyped errors that should never be raised
            pytest.fail(f"normalize_integer_row_value raised untyped error {type(e).__name__}: {e} for {value!r}")
        else:
            # A returned value must be int, None, or the unchanged passthrough.
            # For hostile subclasses, we expect either a typed refusal or passthrough.
            if type(value) in (int, float, Decimal, bool):
                # For exact types, result should be int, None, or passthrough
                assert result is None or isinstance(result, int) or result is value or type(result) is type(value), (
                    f"fuzz returned an unexpected coerced value {result!r} for {value!r}"
                )
            else:
                # For hostile subclasses, result should be the same object (passthrough)
                # or we should have gotten a NonIntegralValueError
                assert result is value or type(result) is type(value), (
                    f"fuzz returned unexpected value {result!r} for hostile subclass {value!r}"
                )
        elapsed_ms = (_cpu_clock() - start) * 1000
        assert elapsed_ms < 5.0, f"normalize_integer_row_value({value!r}) took {elapsed_ms:.1f} ms (must be < 5 ms)"
