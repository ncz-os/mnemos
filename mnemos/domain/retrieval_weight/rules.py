"""Pure bound and step rules for retrieval-weight transitions (V8-O07, job J1).

Every function here is PURE: it reads no database, opens no route, writes
no schema and holds no state. Given the same inputs it returns the same
answer, on every engine, because the arithmetic is decimal and the
comparison happens BEFORE persistence -- which is the whole point of the
design's rule that "the numeric comparison uses decimal strings before
persistence so engine rounding cannot change the accepted interval".

The rules implement the design's sections:

* §6 -- the bound and step computation and the eight acceptance rules;
* §4.6 -- the direction / delta / target consistency rules;
* §11.1 -- the no-self-promotion rule;
* §11.2 -- the mandatory ``signal_id`` requirement.

Why the arithmetic is decimal and not float: the canonical signed form is
a fixed-point string with exactly four decimal places, and a float cannot
carry that form (``0.1 + 0.2 != 0.3`` in binary floating point, and
``0.2`` and ``0.20`` are the same number but not the same string). A
weight that is decided in float and stored in ``NUMERIC(6,4)`` would let
the engine's rounding decide the interval instead of the policy.

Every weight that crosses a boundary is BOUNDED at the entry: the
accepted text length and the integer-digit count are the documented
:data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_TEXT_LENGTH` and
:data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_INTEGER_DIGITS`
constants (re-exported here for existing callers), so a value the
canonical form cannot carry comes back as the module's typed refusal --
a ``ValueError`` from the coercing functions, ``False`` from the
predicates, a refusal decision with a reason code from
``compute_transition`` -- and never as a ``decimal.InvalidOperation`` or
``decimal.Overflow`` that propagates into the caller's transaction.
Rounding is the computed candidate's licence only (§4 rule 2, §6): a
value supplied by a caller or read from storage must already sit at the
canonical four-decimal scale or be refused.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
from typing import Collection, Optional

from .config import RetrievalWeightConfig, WEIGHT_SCALE_DECIMALS, quantize_weight
from .limits import MAX_INTEGER_MAGNITUDE, MAX_WEIGHT_INTEGER_DIGITS, MAX_WEIGHT_TEXT_LENGTH

# The two documented bounds are declared in the leaf module
# ``mnemos.domain.retrieval_weight.limits`` -- imported there by both
# this module and the configuration parser, which must refuse a value
# past the bound BEFORE any decimal arithmetic runs. They are imported
# here so the existing callers that read them from ``rules`` keep
# working, and so the bounds have exactly one declaration.

#: The text form of a weight: plain fixed-point decimal.
#:
#: The design's canonical form is "a fixed-point string with exactly 4
#: decimal places and no thousands separators", and a weight that crosses
#: a boundary (config, ledger row, signed payload) has to be expressible
#: in that form. The pattern therefore accepts an optional single leading
#: minus, ASCII digits, an optional fraction of ASCII digits, and NOTHING
#: else: no exponent form, no hex literal, no thousands separators, no
#: non-ASCII digits, no leading plus, no underscores. ``Decimal`` would
#: accept all of those, and a value the canonical form cannot carry --
#: ``NaN``, ``Infinity``, ``1e999``, ``0x10``, ``٣٠`` -- is a value the
#: signed payload cannot hold, so it is refused here with a typed refusal
#: rather than coerced.
#:
#: The whole string must match (``fullmatch``), so a value with
#: surrounding whitespace that survived the caller's strip is still
#: refused.
_WEIGHT_TEXT_PATTERN = re.compile(r"-?[0-9]+(?:\.[0-9]+)?\Z")

# ─── Reason codes ────────────────────────────────────────────────────────────
#
# A closed set, not free text. The reason code is part of the signed
# evidence payload, so it has to be a small, stable vocabulary that a
# verifier can compare across engines and across policy versions.

REASON_ACCEPTED = "accepted"
REASON_FEATURE_DISABLED = "feature_disabled"
#: A stored head that sits below the configured minimum. An ordinary
#: transition from such a head would launder an out-of-policy value into
#: a signed record, so it is refused; only a correction repairs it.
REASON_ORIGIN_BELOW_MINIMUM = "origin_below_minimum"
#: The mirror of the above: a stored head above the configured maximum.
REASON_ORIGIN_ABOVE_MAXIMUM = "origin_above_maximum"
REASON_NOT_CANONICAL_SCALE = "not_canonical_scale"
REASON_STEP_EXCEEDS_CAP = "step_exceeds_cap"
REASON_NO_CHANGE = "no_change"
REASON_DIRECTION_DELTA_MISMATCH = "direction_delta_mismatch"
REASON_UNKNOWN_DIRECTION = "unknown_direction"
REASON_SIGN_CONTRADICTS_DIRECTION = "sign_contradicts_direction"
REASON_MISSING_STEP_MAGNITUDE = "missing_step_magnitude"
REASON_TARGET_REQUIRED = "target_required"
REASON_TARGET_NOT_ALLOWED = "target_not_allowed"
#: A reset whose target is not the configured default.
REASON_RESET_TARGET_MISMATCH = "reset_target_mismatch"
REASON_TARGET_OUT_OF_BOUNDS = "target_out_of_bounds"
REASON_SELF_PROMOTION = "self_promotion"
REASON_SIGNAL_ID_REQUIRED = "signal_id_required"
REASON_SIGNAL_ID_INVALID = "signal_id_invalid"
#: A weight that cannot be carried in the canonical form: not plain
#: fixed-point decimal text, or finite but beyond the range the canonical
#: four-decimal form can hold. A refusal like every other, so a caller
#: that feeds an unrepresentable weight gets a decision with a reason code
#: instead of an arbitrary exception that propagates into its transaction.
REASON_WEIGHT_NOT_REPRESENTABLE = "weight_not_representable"

#: The transition directions, in the design's vocabulary.
DIRECTION_INCREASE = "increase"
DIRECTION_DECREASE = "decrease"
DIRECTION_RESET = "reset"
DIRECTION_CORRECTION = "correction"
#: Not a direction a stored transition may carry: the classification of a
#: movement that goes nowhere and names no target. A no-change
#: transition is refused (§6 rule 4) unless it is an explicit
#: correction, so this label never reaches a signed record.
DIRECTION_NO_CHANGE = "no_change"
DIRECTIONS = (DIRECTION_INCREASE, DIRECTION_DECREASE, DIRECTION_RESET, DIRECTION_CORRECTION)

#: The longest ``signal_id`` this build accepts. The id is client
#: supplied, is part of the signed evidence payload, and is a component
#: of the per-memory UNIQUE key, so it is bounded rather than free text.
MAX_SIGNAL_ID_LENGTH = 256

#: The smallest ``signal_id`` this build accepts, in characters.
MIN_SIGNAL_ID_LENGTH = 1

#: The weight bounds (:data:`MAX_WEIGHT_TEXT_LENGTH` and
#: :data:`MAX_WEIGHT_INTEGER_DIGITS`) are declared in the leaf module
#: ``mnemos.domain.retrieval_weight.limits`` and imported above; see the
#: import comment there and in that module for the reasoning.

#: The decimal precision the candidate computation runs in.
#:
#: The default decimal context carries 28 significant digits, which is
#: not enough for the widest pair of accepted operands: a weight of up
#: to :data:`MAX_WEIGHT_INTEGER_DIGITS` integer digits plus a fraction
#: of up to :data:`MAX_WEIGHT_TEXT_LENGTH` characters can carry more
#: than 28 significant digits between them, and an ADDITION in the
#: default context would round the sum BEFORE the intended
#: ``ROUND_HALF_EVEN`` quantize to the canonical scale. A sum such as
#: ``0.3000 + 0.00005000000000000000000000001`` would therefore come
#: back as ``0.3000`` (the 28-digit context has already dropped the
#: exact tie) where the exact sum rounds to ``0.3001``.
#:
#: The bound is generous and exact: the widest accepted operand has at
#: most :data:`MAX_WEIGHT_INTEGER_DIGITS` integer digits and at most
#: :data:`MAX_WEIGHT_TEXT_LENGTH` characters in total, so the widest
#: exact sum of two accepted operands fits well within
#: ``2 * MAX_WEIGHT_TEXT_LENGTH + MAX_WEIGHT_INTEGER_DIGITS``
#: significant digits. The computation runs in a local context at that
#: precision, so the sum is EXACT and only the documented quantize
#: rounds -- on every engine, with the same rounding mode.
_CANDIDATE_CONTEXT_PRECISION = 2 * MAX_WEIGHT_TEXT_LENGTH + MAX_WEIGHT_INTEGER_DIGITS


def _direction_label(direction: object) -> str:
    """Normalise a direction value to its lower-case label, or ``""``.

    A direction is a strict label from the closed vocabulary, and only
    a ``str`` can carry one. Any other value -- an integer, bytes, a
    list, an object -- is refused as the empty label, which is outside
    the vocabulary, so the caller returns its typed refusal (``False``
    for the predicates, the ``unknown_direction`` decision from
    ``compute_transition``) instead of raising an ``AttributeError``
    from a ``.strip()`` call on a value that has none.
    """
    if not isinstance(direction, str):
        return ""
    return direction.strip().lower()


def _identity_text(value: object) -> str:
    """The stripped text of an identity value, or ``""`` for a non-string.

    The owner, subject and signal-source identities are compared as
    text, and only a ``str`` can carry one. Any other value is treated
    as an UNKNOWN identity -- the empty string -- which is the refusal
    the rules already apply to a missing identity (a positive movement
    whose provenance is unknown fails closed), so a caller that passes
    a non-string identity gets the typed refusal instead of an
    ``AttributeError``.
    """
    if not isinstance(value, str):
        return ""
    return value.strip()


def _trusted_source_texts(trusted_sources: object) -> set[str]:
    """The stripped text of every configured trusted source, or the empty set.

    The configured trusted sources are an iterable collection of signal
    source names, and the self-promotion rule reads them as a set of
    names. A value that is not an iterable collection -- an integer, a
    ``None``, an arbitrary object -- configures NO trusted sources: the
    exemption cannot be read from a value that cannot be iterated, so
    the rule applies and the movement is judged by the identities. The
    ``TypeError`` from iterating a non-collection is the typed refusal
    the rules already give a missing configuration, never an arbitrary
    exception that propagates into the caller's transaction.

    An item whose ``str()`` raises is skipped like a name that cannot
    be read: it configures nothing, and the rule still applies.
    """
    if isinstance(trusted_sources, (str, bytes)):
        # A bare string is not a collection of sources: iterating it
        # would yield characters, which is not what an operator meant
        # by a configured source name. It configures nothing.
        return set()
    try:
        iterator = iter(trusted_sources)
    except TypeError:
        return set()
    texts: set[str] = set()
    try:
        for item in iterator:
            try:
                texts.add(str(item).strip())
            except Exception:  # pragma: no cover - an item whose str() raises
                continue
    except TypeError:
        return set()
    return texts


def _fixed_text_length(value: Decimal) -> int:
    """The length of the fixed-point text a finite ``Decimal`` would render as.

    The documented text bound counts the characters of the plain
    fixed-point form -- an optional leading minus, ASCII digits, an
    optional fraction of ASCII digits, and nothing else. A ``Decimal``
    carries the same value in a different shape (a digit tuple and an
    exponent), and ``str()`` of a ``Decimal`` can render in scientific
    notation (``Decimal('1E-100')`` renders as ``'1E-100'``, six
    characters, while its fixed-point text is 102), so the length of
    ``str()`` is not the bound. This function computes the length of the
    FIXED-POINT text instead, which is exactly the length the same value
    would have if it were written as text -- and therefore exactly the
    quantity the documented bound counts for both forms.

    The result is the sign (1 when negative), plus the digits, plus the
    point and the padding the exponent implies:

    * ``exponent >= 0``: the text is the digits followed by that many
      zeros -- no point at all.
    * ``exponent < 0`` with digits before the point: the text is the
      digits with a point ``digits + exponent`` places from the right.
    * ``exponent < 0`` with no digits before the point: the text is
      ``"0."``, then ``-exponent - digits`` zeros, then the digits.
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


def to_decimal(value: Optional[Decimal | str | float | int]) -> Decimal:
    """Coerce a weight-ish value to ``Decimal`` without going through float.

    A ``float`` is converted through its shortest round-trip repr
    (``str(0.1) == "0.1"``) so the decimal the caller MEANT is the
    decimal that is used. Converting through ``Decimal(float)`` would
    instead yield the binary expansion ``0.1000000000000000055511151231...``
    and every comparison would be against a number nobody wrote.

    The coercion is strict on purpose. ``Decimal`` accepts far more than
    the canonical fixed-point form the design pins -- ``NaN``,
    ``Infinity``, ``sNaN``, the exponent form ``1e999``, the hex literal
    ``0x10``, non-ASCII digits, digit-grouping underscores, a leading
    plus -- and a value the canonical form cannot carry is a value the
    signed payload cannot hold. NaN and Infinity parse without raising, so
    catching ``InvalidOperation`` alone is not enough: every non-finite
    and every unparsable value is refused here with a typed ``ValueError``
    (never an arbitrary exception like ``InvalidOperation``), so a caller
    that feeds a bad weight gets a refusal it can catch rather than an
    exception that propagates into its transaction.

    The accepted text length and the integer-digit count are BOUNDED at
    the entry (:data:`MAX_WEIGHT_TEXT_LENGTH`,
    :data:`MAX_WEIGHT_INTEGER_DIGITS`). A value past either bound is not
    a weight the canonical form can carry on any engine, and parsing it
    would only produce a decimal that a later ``quantize`` turns into an
    ``InvalidOperation`` or an ``Overflow`` -- so it is refused here,
    with the same typed ``ValueError``, before any arithmetic runs.

    A ``Decimal`` operand is held to the SAME bound as the text form: it
    is refused when its fixed-point text (:func:`_fixed_text_length`)
    would be longer than the documented bound, or when its integer part
    carries more than the documented integer digits, or when it is not
    finite. The bound is a property of the VALUE, not of the form it
    arrives in, so the ``str`` and ``Decimal`` forms of the same value
    always give identical results -- a step of
    ``Decimal('0.00005' + '0'*100 + '1')`` (108 characters of fixed-point
    text) is refused here exactly as the same value written as text is,
    and a 5000-digit ``Decimal`` never reaches the candidate computation.
    A ``Decimal`` that is finite and inside both bounds is carried
    through untouched: the design's rules compare values that were
    already parsed as decimal, and refusing one would make the rules
    unusable against the configuration the loader produced.

    An object whose ``__str__`` raises is a value the entry point cannot
    represent, so it is refused with the same typed ``ValueError`` as
    every other unrepresentable value -- the arbitrary exception from
    ``__str__`` never propagates into the caller's transaction.
    """
    if value is None:
        raise ValueError("weight value is None")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"weight value is not a finite decimal: {value!r}")
        if _fixed_text_length(value) > MAX_WEIGHT_TEXT_LENGTH:
            raise ValueError(
                f"weight value is longer than the documented bound of {MAX_WEIGHT_TEXT_LENGTH} characters: {value!r}"
            )
        if value.adjusted() >= MAX_WEIGHT_INTEGER_DIGITS:
            raise ValueError(f"weight value carries more than {MAX_WEIGHT_INTEGER_DIGITS} integer digits: {value!r}")
        return value
    if isinstance(value, bool):  # bool is an int subclass; refuse it explicitly
        raise ValueError("weight value is a bool")
    if isinstance(value, int):
        if abs(value) >= MAX_INTEGER_MAGNITUDE:
            raise ValueError(f"weight value carries more than {MAX_WEIGHT_INTEGER_DIGITS} integer digits: {value!r}")
        return Decimal(value)
    if isinstance(value, float):
        # A float that is not finite has no canonical form at all.
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError(f"weight value is not a finite decimal: {value!r}")
        text = str(value)
    else:
        try:
            text = str(value)
        except Exception as error:
            # An object whose ``__str__`` raises is not a value the entry
            # point can represent: the arbitrary exception from ``__str__``
            # is refused as the typed ``ValueError`` like every other
            # unrepresentable value, never propagated into the caller's
            # transaction.
            raise ValueError(f"weight value cannot be rendered as text: {value!r}") from error
    if len(text) > MAX_WEIGHT_TEXT_LENGTH:
        raise ValueError(
            f"weight text is longer than the documented bound of {MAX_WEIGHT_TEXT_LENGTH} characters: {value!r}"
        )
    if not _WEIGHT_TEXT_PATTERN.fullmatch(text):
        raise ValueError(f"not a fixed-point decimal value: {value!r}")
    decimal_value = Decimal(text)
    if not decimal_value.is_finite():
        raise ValueError(f"weight value is not a finite decimal: {value!r}")
    if decimal_value.adjusted() >= MAX_WEIGHT_INTEGER_DIGITS:
        raise ValueError(f"weight value carries more than {MAX_WEIGHT_INTEGER_DIGITS} integer digits: {value!r}")
    return decimal_value


def _canonical_decimal(value: Optional[Decimal | str | float | int]) -> Optional[Decimal]:
    """Return ``value`` as a canonical-scale ``Decimal``, or ``None``.

    ``None`` covers both ways a value can fail the predicate questions
    asked of it: a value the entry point cannot represent at all (not
    plain fixed-point decimal text, non-finite, or past the documented
    text and integer-digit bounds) and a value that is representable but
    NOT at the canonical four-decimal scale. For a predicate -- "is this
    inside the cap?", "is this at the canonical scale?" -- both are the
    same answer: no. The caller compares the movement or the target as
    written; rounding is a licence of the computed candidate only.
    """
    try:
        decimal_value = to_decimal(value)
    except ValueError:
        return None
    try:
        if decimal_value != quantize_weight(decimal_value):
            return None
    except InvalidOperation:
        # A finite value whose four-decimal quantization would exceed the
        # decimal context precision cannot be at the canonical scale. A
        # predicate answers "no"; the arbitrary exception never escapes.
        return None
    return decimal_value


def _canonical_form(quantized: Decimal) -> str:
    """The fixed-point string of a value already at the canonical scale.

    The form is FIXED-POINT: the four decimal places are always present
    and the exponent form is never used. ``format(..., "f")`` would do
    that for ordinary magnitudes, but a plain ``str()`` would not, and a
    signed payload that carries ``1E+3`` where every other engine
    carries ``1000.0000`` is a payload two engines disagree about. The
    explicit format therefore fixes the scale, the point and the number
    of places together.

    Negative zero is normalised so exactly one canonical string exists
    per weight: ``-0``, ``-0.0`` and ``-0.0000`` all become ``"0.0000"``,
    the same string ``0`` produces. Without that normalisation two
    canonical strings would exist for the same weight, which is exactly
    the disagreement the canonical form exists to prevent.
    """
    # Normalise negative zero: a sign of zero is not a distinct weight.
    if quantized.is_zero():
        quantized = Decimal("0")
    return f"{quantized:.{WEIGHT_SCALE_DECIMALS}f}"


def canonicalize_candidate(value: Optional[Decimal | str | float | int]) -> str:
    """Return the canonical string of a COMPUTED candidate weight.

    Rounding is allowed here and ONLY here. The design's §6 computation
    ends with ``candidate = round(candidate, 4)``: a candidate is a
    value the rules COMPUTED (``current + signed_step``, clamped into
    the interval), and the rounding is part of that computation -- the
    same rounding mode on every engine. A caller that holds a computed
    candidate and needs its canonical string uses this function.

    A value that is NOT representable at all (not plain fixed-point
    decimal text, non-finite, or past the documented text and
    integer-digit bounds) is still a typed ``ValueError`` refusal here:
    the rounding licence covers a computed candidate, not garbage.

    For a value that is supposed to be ALREADY canonical -- a weight
    read from storage, a configured bound, a target an operator wrote
    down -- use :func:`canonical_weight_string`, which refuses instead
    of rounding.
    """
    return _canonical_form(quantize_weight(to_decimal(value)))


def canonical_weight_string(value: Optional[Decimal | str | float | int]) -> str:
    """Return the canonical fixed-point form of a weight.

    The design's canonical form is "a fixed-point string with exactly 4
    decimal places and no thousands separators", so ``1`` becomes
    ``"1.0000"``, ``0.2`` becomes ``"0.2000"`` and ``-0.08`` becomes
    ``"-0.0800"``. Every engine can therefore compare the same weight by
    comparing the same characters, whatever native numeric type it
    stores.

    The value must ALREADY be at the canonical four-decimal scale: a
    value that carries more than four decimal places is refused with a
    typed ``ValueError``, not rounded. Rounding is the computed
    candidate's licence (design §4 rule 2, §6 ``candidate =
    round(candidate, 4)``); a weight supplied by a caller or read from
    storage is compared as written, and rounding it here would render
    ``1.2500`` for a caller's ``1.25001`` -- a number inside the
    interval the caller's own value sits outside of -- and ``0.0000``
    for ``0.00001``. Use :func:`canonicalize_candidate` for a computed
    candidate.

    The value is refused with a typed ``ValueError`` when it is not
    plain fixed-point decimal text -- NaN, Infinity, an exponent form, a
    hex literal, non-ASCII digits, a leading plus -- or when it is past
    the documented text and integer-digit bounds, or when it is a finite
    value whose magnitude is too large for the four-decimal form: the
    quantization would carry more digits than the decimal context
    precision allows, which arrives as ``decimal.InvalidOperation`` and
    is turned into the typed ``ValueError`` here, so a caller never sees
    an arbitrary exception. Negative zero is normalised so exactly one
    canonical string exists per weight: ``-0``, ``-0.0`` and ``-0.0000``
    all become ``"0.0000"``, the same string ``0`` produces. Without that
    normalisation two canonical strings would exist for the same weight,
    which is exactly the disagreement the canonical form exists to prevent.
    """
    decimal_value = to_decimal(value)
    try:
        quantized = quantize_weight(decimal_value)
    except InvalidOperation as exc:
        # A finite value whose four-decimal quantization would exceed the
        # decimal context precision cannot be carried in the canonical
        # form. Refuse it with the typed ValueError this function promises,
        # never with the arbitrary InvalidOperation.
        raise ValueError(f"weight value is beyond the canonical form: {value!r}") from exc
    if decimal_value != quantized:
        raise ValueError(f"weight value is not at the canonical four-decimal scale: {value!r}")
    return _canonical_form(quantized)


@dataclass(frozen=True)
class WeightTransition:
    """A proposed transition, already bounded and rounded.

    ``target_weight`` is ``None`` for an ordinary increase or decrease
    and carries the explicit target for a reset or a correction.
    """

    from_weight: Decimal
    to_weight: Decimal
    delta: Decimal
    direction: str
    target_weight: Optional[Decimal] = None

    @property
    def canonical_from(self) -> str:
        return canonical_weight_string(self.from_weight)

    @property
    def canonical_to(self) -> str:
        return canonical_weight_string(self.to_weight)

    @property
    def canonical_delta(self) -> str:
        return canonical_weight_string(self.delta)

    @property
    def canonical_target(self) -> str:
        if self.target_weight is None:
            return ""
        return canonical_weight_string(self.target_weight)


@dataclass(frozen=True)
class TransitionDecision:
    """The outcome of applying the rules to one proposed transition.

    ``accepted`` says whether the transition may be written; ``reason_code``
    says why not, from the closed vocabulary above. ``transition`` is the
    bounded, rounded transition when the rules accepted it and ``None``
    when they refused it -- a refused transition carries no numbers,
    because a half-built transition that a caller could still use is how
    an out-of-bounds weight reaches the ledger.
    """

    accepted: bool
    reason_code: str
    transition: Optional[WeightTransition] = None

    @property
    def accepted_transition(self) -> WeightTransition:
        """The accepted transition; raises when the decision was a refusal."""
        if self.transition is None:
            raise ValueError(f"transition refused: {self.reason_code}")
        return self.transition


def compute_candidate_weight(
    current_weight: Optional[Decimal | str | float | int],
    signed_step_magnitude: Decimal | str | float | int,
    config: RetrievalWeightConfig,
) -> Decimal:
    """Compute the candidate weight for a signed step.

    This is the design's §6 computation, in order:

    1. ``current`` is the verified weight, or the configured default when
       the memory row carries no weight yet;
    2. ``candidate = current + signed_step_magnitude``;
    3. ``candidate`` is clamped into the configured interval;
    4. ``candidate`` is rounded to the canonical four-decimal scale.

    Clamping before rounding is safe because both ends of the interval
    are themselves at the four-decimal scale: an interior candidate can
    round down to the interval's floor but never through it.

    The addition runs in a local decimal context wide enough for the
    widest pair of accepted operands (:data:`_CANDIDATE_CONTEXT_PRECISION`),
    not in the default 28-significant-digit context: the sum must be
    EXACT before the documented ``ROUND_HALF_EVEN`` quantize, because a
    step with more fraction digits than the default context can carry
    would otherwise be rounded by the context BEFORE the quantize --
    and a tie at the fifth decimal would round the wrong way, or not at
    all. The quantize itself stays at the canonical scale and the same
    rounding mode on every engine.
    """
    current = config.default_weight if current_weight is None else to_decimal(current_weight)
    step = to_decimal(signed_step_magnitude)
    with localcontext() as ctx:
        ctx.prec = _CANDIDATE_CONTEXT_PRECISION
        candidate = current + step
        if candidate < config.min_weight:
            candidate = config.min_weight
        elif candidate > config.max_weight:
            candidate = config.max_weight
        return quantize_weight(candidate)


def is_canonical_scale(value: Decimal | str | float | int) -> bool:
    """True when the value is already at the canonical four-decimal scale.

    The design's §4.5 says a candidate is ROUNDED to four decimal
    places, and that rounding belongs to the COMPUTATION of a
    candidate -- the weight a transition proposes. It is not a licence
    to round a value that is supposed to be already canonical: §7.2
    check 8 requires a stored weight to carry exactly four decimal
    places, and a verifier re-running the rules against a stored row
    has to be able to tell "this row was written at the canonical
    scale" from "this row carries a number that would have to be
    rounded before it could be canonical".

    So the check is EXACT: the value must equal its own four-decimal
    quantization. A value that does not is refused, not repaired --
    rounding it here would change the number a caller asked about and
    hide the fact that the stored value is not canonical. A value the
    entry point cannot represent at all (not plain fixed-point decimal
    text, non-finite, past the documented bounds, or a finite value too
    large to be quantized at all -- whose four-decimal quantization would
    exceed the decimal context precision) is not at the canonical scale
    either, and is reported as such rather than raised: a predicate
    answers "no", it does not propagate a ``decimal`` exception.
    """
    return _canonical_decimal(value) is not None


def validate_transition_bounds(
    from_weight: Decimal | str | float | int,
    to_weight: Decimal | str | float | int,
    config: RetrievalWeightConfig,
) -> bool:
    """True when both ends of the transition sit inside the interval.

    The destination must be inside the configured interval. The origin
    must be too: it is the previously verified weight, and a weight that
    is already outside the interval means the stored head and the policy
    disagree -- accepting a transition from there would launder an
    out-of-policy value into a signed record.

    Both ends must also be at the canonical four-decimal scale, because
    a value that is not is not a value the canonical form can carry
    without a rounding step, and a rounding step at the boundary is
    exactly the engine-dependent rounding the design forbids. A value
    the entry point cannot represent at all is reported as outside the
    transition rather than raised: the predicate answers "no".
    """
    origin = _canonical_decimal(from_weight)
    destination = _canonical_decimal(to_weight)
    if origin is None or destination is None:
        return False
    if destination < config.min_weight or destination > config.max_weight:
        return False
    if origin < config.min_weight or origin > config.max_weight:
        return False
    return True


def validate_correction_bounds(
    to_weight: Decimal | str | float | int,
    config: RetrievalWeightConfig,
) -> bool:
    """True when a correction's destination sits inside the interval.

    A correction is the operator's reconciliation path (§9.2): it exists
    to bring a head that disagrees with the policy BACK into the
    policy. Its ORIGIN is therefore allowed to be outside the interval
    -- that is the situation it repairs -- while its DESTINATION must be
    inside, because a correction that lands outside the interval would
    leave the head still disagreeing with the policy, and the next
    transition would be refused again.

    The destination must still be at the canonical scale: a correction
    writes a signed value, and a signed value has to be canonical.

    The UPPER end is the configured maximum, not the widest interval the
    policy could ever name. A weight only ever lowers rank (§2
    invariant 7), so an operator repair must not promote a head above
    the ceiling the deployment itself chose; a deployment that wants
    headroom sets a higher ``max_weight``. A destination the entry point
    cannot represent at all is reported as outside the interval rather
    than raised: the predicate answers "no".
    """
    destination = _canonical_decimal(to_weight)
    if destination is None:
        return False
    return config.min_weight <= destination <= config.max_weight


def validate_step_cap(
    delta: Decimal | str | float | int,
    config: RetrievalWeightConfig,
) -> bool:
    """True when the movement is inside the configured per-step cap.

    The cap bounds the movement of ONE transition, so a refusal here is
    what stops a single signal from walking the whole interval. A
    configured step of zero or less can never accept anything, and is
    reported as a refusal rather than as an accept-all.

    The movement is compared AS SUPPLIED and must be at the canonical
    scale: rounding is the computed candidate's licence (§6 ``candidate
    = round(candidate, 4)``), and a movement a caller supplies is not a
    computed candidate. A movement that is not at the canonical scale is
    refused rather than rounded into the cap -- ``0.08004`` does not fit
    a cap of ``0.08``, whatever it would round to -- and a movement the
    entry point cannot represent at all (not plain fixed-point decimal
    text, non-finite, past the documented bounds, or a finite value too
    large for the four-decimal form, whose quantization would raise
    ``decimal.InvalidOperation``) is refused the same way, so a bad input
    is a False the caller can act on instead of an arbitrary exception. A
    transition whose movement WAS computed rounds it before it gets here,
    so the canonical movement is compared exactly.
    """
    movement = _canonical_decimal(delta)
    if movement is None:
        return False
    if config.step <= Decimal("0"):
        return False
    return abs(movement) <= config.step


def validate_direction_delta(
    direction: str,
    delta: Decimal | str | float | int,
    target_weight: Optional[Decimal | str | float | int],
    config: RetrievalWeightConfig,
    to_weight: Optional[Decimal | str | float | int] = None,
) -> bool:
    """True when the direction, delta and target agree (design §4.6).

    * ``increase`` requires a positive delta and no target;
    * ``decrease`` requires a negative delta and no target;
    * ``reset`` requires a target equal to the configured default;
    * ``correction`` requires a target equal to the new weight.

    The direction is a strict label derived from the transition, not a
    free preference, so a row that violates these rules fails
    verification even when its signature is valid.

    ``to_weight`` is the weight the transition moves TO. It is required
    for the ``correction`` rule, because §4.6 rule 5 says a correction's
    target IS its destination: without the destination the check could
    not tell a correction that names its own destination from one that
    names a different weight, and the check would pass a record whose
    signed target disagrees with its signed destination. When it is
    omitted for a correction, the rule cannot be satisfied and the
    correction is refused -- a check that cannot be evaluated must not
    report success.

    Every value the rule compares -- the delta, and the target and the
    destination where the direction consumes them -- is compared AS
    SUPPLIED and must be at the canonical four-decimal scale: a value
    that is not would have to be rounded before it could be canonical,
    and rounding is the computed candidate's licence (§4 rule 2), not
    the rule's. A value the entry point cannot represent at all is
    refused the same way, so the predicate answers False instead of
    propagating a ``decimal`` exception.
    """
    movement = _canonical_decimal(delta)
    if movement is None:
        return False
    name = _direction_label(direction)

    if name == DIRECTION_INCREASE:
        if movement <= Decimal("0"):
            return False
        return target_weight is None

    if name == DIRECTION_DECREASE:
        if movement >= Decimal("0"):
            return False
        return target_weight is None

    if name == DIRECTION_RESET:
        if target_weight is None:
            return False
        target = _canonical_decimal(target_weight)
        if target is None:
            return False
        return target == config.default_weight

    if name == DIRECTION_CORRECTION:
        if target_weight is None:
            return False
        # §4.6 rule 5: the target IS the destination.
        if to_weight is None:
            return False
        target = _canonical_decimal(target_weight)
        destination = _canonical_decimal(to_weight)
        if target is None or destination is None:
            return False
        if target != destination:
            return False
        # §9.2: the target must be inside the configured bounds. The
        # bound is checked here as well as in the caller, because a
        # verifier re-running this rule against a stored row has to
        # reach the same answer the writer did.
        if target < config.min_weight or target > config.max_weight:
            return False
        return True

    return False


def derive_direction(
    from_weight: Decimal | str | float | int,
    to_weight: Decimal | str | float | int,
    target_weight: Optional[Decimal | str | float | int],
    config: RetrievalWeightConfig,
) -> str:
    """Derive the direction label from the transition itself.

    The direction is not free metadata: it is classified from the delta
    and the target so the same movement cannot be recorded under two
    names. An ordinary move is an increase or a decrease; a move that
    names the configured default as its target is a reset; a move that
    names any other explicit target is a correction.

    A movement of NOTHING with no target is ``no_change``, not a reset.
    A reset is a move that NAMES the configured default as its target
    (§4.6 rule 4), and a transition that names no target has not asked
    to go back to the default -- it has asked to move, and moved
    nowhere. Calling that a reset would let a no-change transition be
    written under the name of an operator action.

    A movement of nothing WITH a target is classified by the target, so
    the label agrees with the rule that allows it: §6 rule 4 refuses a
    no-change transition unless it is an explicit correction, and a
    correction that moves nothing is exactly the case the rule names.
    A classification that said "no_change" for a movement that carries
    a target would leave the caller with a label the rules refuse,
    which is why the target decides.
    """
    movement = to_decimal(to_weight) - to_decimal(from_weight)
    if target_weight is not None:
        target = to_decimal(target_weight)
        if target == config.default_weight:
            return DIRECTION_RESET
        return DIRECTION_CORRECTION
    if movement > Decimal("0"):
        return DIRECTION_INCREASE
    if movement < Decimal("0"):
        return DIRECTION_DECREASE
    return DIRECTION_NO_CHANGE


def check_self_promotion(
    memory_owner_id: str,
    subject_id: str,
    delta: Decimal | str | float | int,
    *,
    direction: str = "",
    signal_source: str = "",
    trusted_sources: Collection[str] = (),
    is_root: bool = False,
    is_correction: bool = False,
) -> bool:
    """True when the transition must be refused as self-promotion (§11.1).

    A subject may not raise the weight of a memory it wrote itself. The
    rule is about a POSITIVE movement, so an owner lowering its own
    memory stays allowed -- an owner demoting its own memory is a
    legitimate correction, not an attack.

    Three things lift the refusal, each of them named by the design:

    * a different subject -- somebody else vouching for the memory;
    * a configured trusted source -- an operator has said which signal
      sources may raise a weight;
    * a root correction -- the operator path, which is a separate
      signed operation rather than a signal.

    A root INCREASE is not one of the exemptions: the design lifts the
    refusal for "a root correction", and a root increase is still a
    signal about a memory the subject wrote.

    The root exemption is decided by ``is_correction``, NOT by the
    direction label. A direction label is a NAME the caller supplies,
    and a caller that labels an ordinary increase "correction" would
    otherwise walk straight through the rule. What makes a transition
    a correction is a structural fact about it -- it names an explicit
    target, and that target is its destination -- and the caller
    reports that fact here.

    A movement with an UNKNOWN owner or subject is refused rather than
    allowed. The rule compares the two identities, and without both of
    them the comparison cannot be made; a positive movement whose
    provenance is unknown is exactly the case the rule exists for, so
    it fails closed. A caller that legitimately cannot name the owner
    does not get to raise a weight on that basis.

    A ``trusted_sources`` value that is not an iterable collection
    configures NO trusted sources: the exemption cannot be read from a
    value that cannot be iterated, so the rule applies and the movement
    is judged by the identities. A ``TypeError`` from iterating a
    non-collection never propagates into the caller's transaction.
    """
    movement = to_decimal(delta)
    if movement <= Decimal("0"):
        return False

    source = _identity_text(signal_source)
    if source and source in _trusted_source_texts(trusted_sources):
        return False

    if is_root and is_correction:
        return False

    owner = _identity_text(memory_owner_id)
    subject = _identity_text(subject_id)
    if not owner or not subject:
        return True
    return owner == subject


def validate_signal_id(signal_id: Optional[str]) -> bool:
    """True when ``signal_id`` is a usable idempotency key (§11.2).

    The id is client supplied, is part of the signed evidence payload
    and is a component of the per-memory, per-subject UNIQUE key that
    makes a replay a no-op. It is therefore required, bounded, and free
    of control characters.
    """
    if signal_id is None:
        return False
    if not isinstance(signal_id, str):
        return False
    if len(signal_id) < MIN_SIGNAL_ID_LENGTH or len(signal_id) > MAX_SIGNAL_ID_LENGTH:
        return False
    if not signal_id.strip():
        return False
    if any(character < " " or character == "\x7f" for character in signal_id):
        return False
    return True


def requires_signal_id(direction: str) -> bool:
    """True when the direction must carry a ``signal_id``.

    Ordinary signals must: they are replayable requests, and the
    idempotency key is what makes a repeat return the original
    transition instead of writing a second one. The operator paths
    (reset, correction) are signed operator actions, not signals, and
    are identified by their own audit identity.

    A direction that is not a string is not a direction at all, so the
    predicate answers ``False`` rather than raising an ``AttributeError``
    on a value that has no ``.strip()``.
    """
    return _direction_label(direction) in (DIRECTION_INCREASE, DIRECTION_DECREASE)


def compute_transition(
    current_weight: Optional[Decimal | str | float | int],
    config: RetrievalWeightConfig,
    *,
    direction: str,
    step_magnitude: Optional[Decimal | str | float | int] = None,
    target_weight: Optional[Decimal | str | float | int] = None,
    memory_owner_id: str = "",
    subject_id: str = "",
    signal_id: Optional[str] = None,
    signal_source: str = "",
    trusted_sources: Collection[str] = (),
    is_root: bool = False,
) -> TransitionDecision:
    """Apply every rule to one proposed transition and return the decision.

    The order of the checks is the order the design states them in, and
    each refusal carries the reason code that says which rule stopped
    it, because the reason code is part of the signed evidence of a
    refused signal too.

    The rules are applied in this order:

    0. the direction -- a label outside the closed vocabulary is refused
       first, because it selects every rule that follows;
    1. the feature switch -- a deployment that did not enable the
       feature refuses every transition, so no row can be written while
       it is off;
    2. the target shape -- a reset or a correction must name a target,
       an increase or a decrease must not;
    3. the destination -- the new weight is clamped into the interval
       and rounded to the canonical scale; an explicit target is carried
       exactly and must already be canonical;
    4. the bounds -- both ends of the transition must sit inside the
       interval, except for a correction, whose ORIGIN is allowed to be
       outside because repairing an out-of-policy head is what a
       correction is for; an ordinary candidate is clamped, so only its
       origin can fail. The origin must additionally be at the canonical
       four-decimal scale on EVERY branch (§4 rule 5, §7.2 check 8): a
       correction may start from a head outside the interval, but never
       from a value the canonical form cannot carry;
    5. the step cap -- the movement must fit inside one step;
    6. the no-change rule -- a transition that moves nothing is refused
       unless it is an explicit correction with a target;
    7. the direction consistency rules;
    8. the self-promotion rule;
    9. the ``signal_id`` requirement.
    """
    name = _direction_label(direction)
    if name not in DIRECTIONS:
        return TransitionDecision(False, REASON_UNKNOWN_DIRECTION)
    if not config.is_enabled:
        return TransitionDecision(False, REASON_FEATURE_DISABLED)

    if name in (DIRECTION_RESET, DIRECTION_CORRECTION):
        if target_weight is None:
            return TransitionDecision(False, REASON_TARGET_REQUIRED)
    elif target_weight is not None:
        return TransitionDecision(False, REASON_TARGET_NOT_ALLOWED)

    # The weight inputs are coerced here, not by the bare ``to_decimal``
    # calls below: an input that is not plain fixed-point decimal text --
    # NaN, Infinity, an exponent form, a hex literal -- is a refusal like
    # every other, so the caller gets a decision with a reason code
    # instead of an arbitrary exception that propagates into its
    # transaction. The origin is also quantized here, and that quantization
    # can raise ``decimal.InvalidOperation`` for a finite value too large
    # for the four-decimal form; that is a weight the canonical form cannot
    # carry either, so it is the same refusal.
    try:
        raw_origin = config.default_weight if current_weight is None else to_decimal(current_weight)
    except ValueError:
        return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)
    try:
        origin = quantize_weight(raw_origin)
    except InvalidOperation:
        return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)

    if name == DIRECTION_CORRECTION:
        try:
            raw_target = to_decimal(target_weight)
        except ValueError:
            return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)
        if not is_canonical_scale(raw_target):
            # An explicit target is stated EXACTLY by the operator. The
            # design's rounding rule is about a COMPUTED candidate
            # (``current + signed_step``), not about a number somebody
            # wrote down, and a target that cannot be carried in the
            # canonical form is a target the signed payload cannot
            # hold without changing it.
            return TransitionDecision(False, REASON_NOT_CANONICAL_SCALE)
        target = quantize_weight(raw_target)
        if not validate_correction_bounds(target, config):
            return TransitionDecision(False, REASON_TARGET_OUT_OF_BOUNDS)
        destination = target
    elif name == DIRECTION_RESET:
        try:
            raw_target = to_decimal(target_weight)
        except ValueError:
            return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)
        if not is_canonical_scale(raw_target):
            return TransitionDecision(False, REASON_NOT_CANONICAL_SCALE)
        target = quantize_weight(raw_target)
        if target != config.default_weight:
            return TransitionDecision(False, REASON_RESET_TARGET_MISMATCH)
        destination = config.default_weight
    else:
        if step_magnitude is None:
            return TransitionDecision(False, REASON_MISSING_STEP_MAGNITUDE)
        try:
            signed = to_decimal(step_magnitude)
        except ValueError:
            return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)
        # The direction carries the sign of the movement; a magnitude
        # whose sign disagrees with the direction is refused rather than
        # silently reinterpreted.
        if name == DIRECTION_INCREASE and signed < Decimal("0"):
            return TransitionDecision(False, REASON_SIGN_CONTRADICTS_DIRECTION)
        if name == DIRECTION_DECREASE and signed > Decimal("0"):
            return TransitionDecision(False, REASON_SIGN_CONTRADICTS_DIRECTION)
        destination = compute_candidate_weight(origin, signed, config)
        target = None

    try:
        movement = quantize_weight(destination - origin)
    except InvalidOperation:
        # The movement between the origin and the destination could not be
        # carried in the canonical four-decimal form. That is a weight the
        # signed payload cannot hold, so it is a refusal like every other,
        # never an arbitrary exception propagating into the caller's
        # transaction.
        return TransitionDecision(False, REASON_WEIGHT_NOT_REPRESENTABLE)

    # The ORIGIN must sit at the canonical four-decimal scale on EVERY
    # branch (§4 rule 5, §7.2 check 8): a stored head the canonical form
    # cannot carry is refused, not rounded, whether the transition is an
    # ordinary move or a correction. A correction's ORIGIN is allowed to
    # sit OUTSIDE the interval -- repairing an out-of-policy head is
    # what a correction is for (§9.2) -- but it is not allowed to be a
    # value the canonical form cannot carry, and rounding it here would
    # silently write the rounded head as the transition's origin.
    if not is_canonical_scale(raw_origin):
        return TransitionDecision(False, REASON_NOT_CANONICAL_SCALE)

    if name != DIRECTION_CORRECTION:
        # An ordinary candidate is CLAMPED into the interval before it
        # gets here, so a failure of this check can only be an origin
        # outside the interval -- which is why the reason codes below
        # name the origin and not the destination. Structural checks
        # (rounding, the step cap, the no-change rule) run first, but
        # the interval check precedes the step cap so an out-of-policy
        # head is reported as such rather than as an oversized move.
        if origin < config.min_weight:
            return TransitionDecision(False, REASON_ORIGIN_BELOW_MINIMUM)
        if origin > config.max_weight:
            return TransitionDecision(False, REASON_ORIGIN_ABOVE_MAXIMUM)

    if not validate_step_cap(movement, config):
        return TransitionDecision(False, REASON_STEP_EXCEEDS_CAP)

    if movement == Decimal("0") and name != DIRECTION_CORRECTION:
        return TransitionDecision(False, REASON_NO_CHANGE)

    effective_target = target

    # §4.6 rule 5: a correction's target IS its destination, and §4.6
    # rule 6: a row that breaks the rule fails verification even when
    # its signature is valid. The rule is enforced HERE, in the
    # validator, so a verifier re-running it against a stored row
    # applies exactly the check the writer applied.
    if not validate_direction_delta(name, movement, effective_target, config, to_weight=destination):
        # Every direction reaches this line only after its target SHAPE
        # was checked and, for a reset, after its target was fixed to the
        # configured default, so the remaining refusals are the two sign
        # rules, each already established by the sign of the movement.
        # A more specific code -- ``reset_target_mismatch`` -- is what
        # the verifier reports for a STORED row whose signed target is
        # not the configured default (§4.6 rule 6); here that case was
        # refused one check earlier, by name.
        if name == DIRECTION_RESET:
            return TransitionDecision(False, REASON_RESET_TARGET_MISMATCH)
        return TransitionDecision(False, REASON_DIRECTION_DELTA_MISMATCH)

    # The self-promotion rule looks at the SIGN of the movement, and the
    # root exemption is decided by the STRUCTURE of the transition
    # (a correction names an explicit target that is its destination),
    # not by the label the caller supplied.
    if check_self_promotion(
        memory_owner_id,
        subject_id,
        movement,
        direction=name,
        signal_source=signal_source,
        trusted_sources=trusted_sources,
        is_root=is_root,
        is_correction=(name == DIRECTION_CORRECTION and effective_target is not None),
    ):
        return TransitionDecision(False, REASON_SELF_PROMOTION)

    if requires_signal_id(name) and not validate_signal_id(signal_id):
        if signal_id is None or not str(signal_id).strip():
            return TransitionDecision(False, REASON_SIGNAL_ID_REQUIRED)
        return TransitionDecision(False, REASON_SIGNAL_ID_INVALID)

    return TransitionDecision(
        True,
        REASON_ACCEPTED,
        WeightTransition(
            from_weight=origin,
            to_weight=destination,
            delta=movement,
            direction=name,
            target_weight=effective_target,
        ),
    )
