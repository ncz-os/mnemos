"""Engine-native numeric row normalization for the persistence layer.

Oracle (``NUMBER`` columns through python-oracledb) and Db2
(``DECIMAL``/``NUMERIC`` columns through ibm_db_dbi) hand integer-typed
columns back as :class:`decimal.Decimal` values. The other shipped engines
(sqlite, postgres, mysql, mariadb) hand them back as ``int``/``float``.

The portability surfaces (MPF export, MIF/CHARON, the federation feed) and
the MPF importer read those columns and serialize them. An integer-typed
field that reaches JSON as ``Decimal("75")`` serializes as the STRING
``"75"``, and a strict importer then refuses the record — so an
export-then-import round trip fails on Oracle and Db2 even though the
stored value is a plain integer.

The contract here is deliberately narrow:

* :func:`decimal_as_int` decides integrality from the Decimal's
  :meth:`~decimal.Decimal.as_tuple` exponent, WITHOUT formatting the value
  or calling ``int()`` on it, so a hostile Decimal (``NaN``, ``Infinity``,
  ``1E+100000``, a 1,000,000-digit integer) is classified in constant time
  and never renders an unbounded string, and the integrality check costs
  O(len(digits)) time and memory with NO allocation proportional to
  ``abs(exp)`` (a tiny ``Decimal('1E-999999999')`` is classified in
  microseconds, not by padding a billion zeros). A Decimal whose adjusted
  exponent is above 38 digits is refused with :class:`NonIntegralValueError`
  rather than expanded; the integer-typed columns this layer serves are
  bounded, so a value that large is not a legitimate integer anyway.
* :func:`normalize_row_value` converts an integral Decimal to ``int`` and
  KEEPS a non-integral Decimal as ``Decimal`` (it does NOT convert to
  ``float``, which would silently lose precision); every other value passes
  through unchanged.

  The row-boundary conversion is deliberately NOT restricted to declared
  integer-typed columns: the engines whose drivers hand integral values
  back as ``Decimal`` (Oracle ``NUMBER``, Db2 ``DECIMAL``) would otherwise
  serialize a confidence-like ``NUMBER`` column (``kg_triples.confidence``
  is a bare ``NUMBER`` whose value is a probability) as the STRING
  ``"1"`` and break the export-then-import round trip — the very defect
  this module exists to close. Oracle's float-typed columns (``BINARY_DOUBLE``)
  and every other engine keep the driver's own ``float``/``int`` type
  because ``normalize_row_value`` only touches ``Decimal`` values.
  ``memories.quality_rating`` keeps the decimal-typed columns' driver
  value (oracledb returns ``float`` for ``NUMBER(5,2)``), which the
  portability surfaces compare through ``Decimal(str(x))``.
* :func:`normalize_integer_row_value` refuses a non-integral or
  out-of-bound numeric with :class:`NonIntegralValueError` so a caller that
  knows the column is integer-typed can fail loudly at the row boundary
  instead of emitting an unusable value. ``bool`` is refused for an
  integer-typed field (a boolean is not an integer rating/count here).

Every value echoed in an error message is capped to 64 characters so a
hostile Decimal cannot produce a megabyte-long error string.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

#: The magnitude bound (10**38) above which a Decimal is refused instead of
#: expanded. Integer-typed columns (quality_rating, permission_mode,
#: version_num) are bounded far below this, so a value this large is not a
#: legitimate integer. The bound is checked with a constant-time comparison,
#: never by expanding the value's digits.
_MAGNITUDE_BOUND = Decimal(10) ** 38

#: Cap on any value echoed in an error message, so a hostile Decimal (a
#: 1,000,000-digit integer, an Infinity, a NaN) cannot produce an
#: unbounded error string.
_ECHO_CAP = 64


class NonIntegralValueError(ValueError):
    """A value that must be an integer is a non-integral number.

    Raised by :func:`normalize_integer_row_value` (and the federation
    quality_rating validator) when a numeric row value is fractional,
    non-finite (``NaN``/``Infinity``), boolean, or larger than the
    integer-typed columns can hold. Callers surface this instead of
    rounding, so a corrupted or wrongly-typed stored value is never
    silently rewritten.
    """

    def __init__(self, field: str, value: Any) -> None:
        super().__init__(f"{field} must be an integer, got non-integral value {_cap_echo(value)}")
        self.field = field
        self.value = value


def _cap_echo(value: Any, limit: int = _ECHO_CAP) -> str:
    """Render ``value`` for an error message, capped to ``limit`` characters.

    A hostile Decimal must not produce a megabyte-long error string, so the
    repr is truncated. The truncation marker keeps it obvious the value was
    cut rather than being that short.
    """
    try:
        text = repr(value)
    except Exception:  # noqa: BLE001 -- a value whose repr itself fails
        text = f"<unrepresentable {type(value).__name__}>"
    if len(text) > limit:
        return text[: limit - 3] + "..."
    return text


def _is_decimal(value: Any) -> bool:
    """True when ``value`` is exactly ``Decimal`` (not a subclass).

    A Decimal subclass can override ``as_tuple``, ``__gt__``, ``__lt__``,
    ``is_finite``, or ``__int__`` to raise untyped exceptions. Using
    ``type(value) is Decimal`` ensures we only call methods on the exact
    base class, where we know the C implementation is safe.
    """
    return type(value) is Decimal


def _is_float(value: Any) -> bool:
    """True when ``value`` is exactly ``float`` (not a subclass).

    A float subclass can override ``__int__`` to raise untyped exceptions.
    Using ``type(value) is float`` ensures we only call ``float.__int__``
    on the exact base class, where the C implementation is safe.
    """
    return type(value) is float


def _is_int(value: Any) -> bool:
    """True when ``value`` is exactly ``int`` (not a subclass, not bool).

    ``bool`` is a subclass of ``int``, so ``type(value) is int`` excludes
    both ``bool`` and any int subclass. This is the exact-type check the
    task requires.
    """
    return type(value) is int


def _exceeds_magnitude_bound(value: Decimal, bound: Decimal) -> bool:
    """True when ``|value|`` is strictly greater than ``bound``.

    A magnitude comparison is constant-time in CPython's C decimal (it does
    not materialize the value's digits), so this bounds a hostile Decimal
    (a 1,000,000-digit integer) without the unbounded work that
    ``as_tuple()`` or ``int()`` would do on it. ``NaN`` compares False
    against every comparison and is handled separately by ``is_finite()``.

    Uses ``Decimal.__gt__`` and ``Decimal.__lt__`` directly (not the
    ``>``/``<`` operators) so a hostile subclass that overrides those
    operators cannot raise an untyped exception. The caller must have
    already verified ``type(value) is Decimal``.
    """
    return Decimal.__gt__(value, bound) or Decimal.__lt__(value, -bound)


def decimal_as_int(value: Decimal) -> int | None:
    """``value`` as an exact int, or ``None`` when it carries a fraction.

    Integrality and the magnitude bound are decided WITHOUT formatting the
    value or expanding its digits, so a hostile Decimal is classified in
    constant time:

    * ``NaN``/``sNaN``/``Infinity`` are not finite integers — this helper
      returns ``None`` for them, which the integer-typed normalizer turns
      into a refusal;
    * a Decimal whose magnitude exceeds 10**38 is not expanded (it would
      take unbounded time and produce an unbounded string); this helper
      returns ``None`` so the caller refuses it as out of range. The
      integer-typed columns this layer serves are bounded far below 10**38;
    * a Decimal with a nonzero fractional part (a negative exponent whose
      trailing digits are not all zero) returns ``None``;
    * an integral Decimal within the bound is converted with
      ``Decimal.__int__``, which is safe once the magnitude is known to be
      small.

    The caller must have verified ``type(value) is Decimal`` before calling
    this function, so no overridable method is invoked on a subclass; the
    function re-verifies the exact type itself and refuses a subclass with
    ``None`` so a hostile ``__int__`` override can never run here.

    Integrality is decided from the digit tuple in O(len(digits)) time and
    memory, with NO allocation proportional to ``abs(exp)``: when
    ``abs(exp) >= len(digits)`` the value is integral only if every digit is
    zero (the implied zeros add no nonzero digit, so ``0E-999999999`` stays
    ``0`` without padding a billion zeros); otherwise only the last
    ``abs(exp)`` digits (a slice) decide integrality.
    """
    if type(value) is not Decimal:
        # A subclass may override is_finite/as_tuple/__int__ to raise an
        # untyped exception; refuse it instead of running its overrides.
        return None
    if not Decimal.is_finite(value):
        return None
    if _exceeds_magnitude_bound(value, _MAGNITUDE_BOUND):
        return None
    # Now the value is known finite and small (|value| <= 10**38), so
    # as_tuple() and Decimal.__int__ are bounded. Integrality from the
    # tuple: a negative exponent means there IS a fractional part unless
    # its digits are all zero (e.g. Decimal("75.0") is integral).
    _sign, digits, exp = Decimal.as_tuple(value)
    if exp < 0:
        # The last abs(exp) digits are the fractional part. When
        # abs(exp) >= len(digits), the Decimal has fewer digits than the
        # exponent requires (e.g. Decimal('1E-400') has 1 digit but
        # exp=-400): the implied leading zeros add no nonzero digit, so the
        # value is integral only if every digit is zero — no padding, whose
        # size would be proportional to abs(exp) (up to 1e9 zeros).
        abs_exp = abs(exp)
        if abs_exp >= len(digits):
            integral = all(d == 0 for d in digits)
        else:
            # Slice only: the last abs(exp) digits decide integrality.
            integral = all(d == 0 for d in digits[exp:])
        if not integral:
            return None
    # Base-class conversion: never the value's own __int__, so a hostile
    # subclass (if a caller ever skips the exact-type gate) cannot run.
    return Decimal.__int__(value)


def normalize_row_value(value: Any) -> Any:
    """Normalize one engine-native row value to a JSON-safe Python type.

    An integral ``Decimal`` becomes ``int``; a non-integral ``Decimal`` is
    KEPT as ``Decimal`` (it is NOT converted to ``float``, which would
    silently lose precision — the MPF importer refuses a non-integral
    quality_rating instead of coercing it, and a lossy float would defeat
    that). Every other value passes through unchanged. Used by the
    row-to-dict converters of the engines whose drivers return ``Decimal``
    (Oracle, Db2) so downstream serializers see the same numeric types the
    other four engines produce.

    Uses ``type(value) is Decimal`` (not ``isinstance``) so a hostile
    Decimal subclass that overrides ``as_tuple``, ``__gt__``, or
    ``is_finite`` cannot raise an untyped exception. A subclass passes
    through unchanged.
    """
    if _is_decimal(value):
        as_int = decimal_as_int(value)
        if as_int is not None:
            return as_int
        # Non-integral (fractional, non-finite, or out-of-exponent-range):
        # keep the Decimal so precision is not silently lost. Callers that
        # need a number here handle the Decimal explicitly.
        return value
    return value


def normalize_integer_row_value(field: str, value: Any) -> Any:
    """Normalize an integer-typed row value, refusing a fractional value.

    ``None`` and ``int`` pass through. ``bool`` is REFUSED (a boolean is not
    an integer rating/count on these columns). ``Decimal`` and ``float``
    are accepted only when exactly integral, finite, and within the
    exponent bound; anything else raises :class:`NonIntegralValueError`.
    Subclasses of ``int``, ``float``, or ``Decimal`` are REFUSED with
    :class:`NonIntegralValueError` — a hostile subclass cannot override
    methods to bypass the exact-type checks.

    Uses exact-type checks (``type(value) is int/float/Decimal``) so a
    hostile subclass that overrides ``__int__``, ``as_tuple``, ``__gt__``,
    or ``is_finite`` cannot raise an untyped exception. A subclass is
    refused with :class:`NonIntegralValueError` (the only typed error this
    function raises).
    """
    if value is None:
        return value
    # bool is a subclass of int; refuse it explicitly before any int check.
    if type(value) is bool:
        raise NonIntegralValueError(field, value)
    if _is_int(value):
        return value
    if _is_decimal(value):
        if not Decimal.is_finite(value):
            raise NonIntegralValueError(field, value)
        if _exceeds_magnitude_bound(value, _MAGNITUDE_BOUND):
            raise NonIntegralValueError(field, value)
        as_int = decimal_as_int(value)
        if as_int is None:
            raise NonIntegralValueError(field, value)
        return as_int
    if _is_float(value):
        if float.is_integer(value) and abs(value) <= 1e18:
            return float.__int__(value)
        raise NonIntegralValueError(field, value)
    # Refuse subclasses of int/float/Decimal (hostile overrides).
    # Pass through other types (strings, lists, etc.) unchanged.
    if isinstance(value, (int, float, Decimal)):
        # This is a subclass of int, float, or Decimal - refuse it.
        raise NonIntegralValueError(field, value)
    return value
