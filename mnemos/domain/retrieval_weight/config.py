"""Retrieval-weight configuration (V8-O07, job J1).

The feature is OFF by default: a deployment that does not name it behaves
exactly as it did before this module existed. Nothing here reads or writes
a database, opens a route, or mutates a schema -- this is the configuration
half of the feature and nothing more.

Two sources feed the configuration, in the order MNEMOS uses everywhere
else:

1. the process environment, read through ``mnemos.core.config`` (the
   env-discipline chokepoint every runtime env read in this codebase goes
   through), and
2. the ``[retrieval_weight]`` table of ``config.toml``, read through the
   same settings object the rest of the deployment uses.

The environment wins over the file, which is the precedence every other
MNEMOS settings section already has.

Numeric values are ``Decimal`` from the moment they are parsed. The
design pins a four-decimal-place canonical form for the bytes that get
signed, and a float cannot carry that form: ``0.2`` and ``0.20`` are the
same number but not the same string, and ``0.1 + 0.2`` is not ``0.3`` in
binary floating point. The whole point of the bound and step rules is
that the accepted interval is decided in decimal, before persistence, so
engine rounding cannot change it.

The loader is BOUNDED at load time: every configured weight is held to
the documented text-length and integer-digit bounds (declared once in
the leaf module :mod:`mnemos.domain.retrieval_weight.limits`, the same
constants the rules enforce at their entry) before it is parsed, and a
value past either bound is refused with the fail-soft
warning-and-default behaviour -- one warning naming the setting and the
source, the documented default, and ``fell_back_to_defaults`` -- instead
of being fed to ``Decimal`` or quantized into a ``decimal`` exception.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from typing import Mapping, Optional

from mnemos.core import config as core_config
from mnemos.domain.retrieval_weight.limits import MAX_WEIGHT_INTEGER_DIGITS, MAX_WEIGHT_TEXT_LENGTH

logger = logging.getLogger(__name__)

#: The text form of a configured decimal weight: plain fixed-point decimal.
#:
#: The design's canonical form is "a fixed-point string with exactly 4
#: decimal places and no thousands separators", and a configured value has
#: to be expressible in that form before it can be quantized to it. The
#: pattern therefore accepts an optional single leading minus, ASCII digits,
#: an optional fraction of ASCII digits, and NOTHING else: no exponent
#: form, no hex literal, no thousands separators, no non-ASCII digits, no
#: leading plus. ``Decimal`` would accept all of those, and a value the
#: canonical form cannot carry -- ``1e999``, ``0x10``, ``٣٠`` -- is a value
#: the policy cannot hold, so it is refused here rather than coerced.
#:
#: The whole string must match (``fullmatch``), so a value with surrounding
#: whitespace that survived the caller's strip is still refused.
_DECIMAL_TEXT_PATTERN = re.compile(r"-?[0-9]+(?:\.[0-9]+)?\Z")

#: The text form of a configured integer setting: plain ASCII digits with an
#: optional single leading minus. ``int()`` would accept non-ASCII decimal
#: digits, digit-grouping underscores and a leading plus, so a value like
#: ``'٣٠'`` or ``'1_0'`` would otherwise parse as a whole number the
#: operator never wrote. Only plain ASCII digits are a whole number here.
_INTEGER_TEXT_PATTERN = re.compile(r"-?[0-9]+\Z")

#: The canonical weight scale: exactly four decimal places.
#:
#: The design's canonical form is "a fixed-point string with exactly 4
#: decimal places and no thousands separators", so every weight that
#: crosses a boundary (config, ledger row, signed payload) is quantized
#: to this scale. Two engines that store the same weight in different
#: native types (SQLite ``REAL``, PostgreSQL ``NUMERIC(6,4)``, Oracle
#: ``NUMBER(6,4)``) then agree on the value they hold.
WEIGHT_SCALE = Decimal("0.0001")

#: The number of decimal places in the canonical weight form. The
#: canonical string is FIXED-POINT with exactly this many places, so a
#: signed payload never carries an exponent form.
WEIGHT_SCALE_DECIMALS = 4

#: The weight assumed when a memory row carries no verified weight.
#:
#: Every documented default is written at the canonical four-decimal
#: scale: the resolved configuration carries its fallbacks and its
#: parsed values in ONE scale, so a verifier that compares the
#: configuration's own text never meets the same weight at two scales
#: (``Decimal('0.20')`` beside ``Decimal('0.2500')``).
DEFAULT_WEIGHT = Decimal("1.0000")

#: The default bounds and step from the design's configuration table.
DEFAULT_MIN_WEIGHT = Decimal("0.2000")
DEFAULT_MAX_WEIGHT = Decimal("1.0000")
DEFAULT_STEP = Decimal("0.0800")
DEFAULT_DECAY_HALFLIFE_DAYS = 90
DEFAULT_MAX_PER_DAY = 10
DEFAULT_SIGNAL_COOLDOWN_SECONDS = 30

#: The documented ranges each numeric setting must fall inside. A value
#: outside its range is a configuration mistake, not a request for a
#: wider interval: the design fixes these ranges so a typo cannot open a
#: range that lets a weight leave the documented band.
#:
#: The lower bound is EXCLUSIVE only where the design says so. The
#: design's own notation is ``[0.05, 1.00]`` (closed), ``(0, 0.20]``
#: (open at zero) and ``(0, 3650]`` (open at zero) for the half-life,
#: against ``[1, 100]`` for the daily cap and ``[0, 86400]`` for the
#: cooldown. Each range therefore carries whether its lower bound is
#: included, because a zero cooldown is a legitimate "no cooldown" and a
#: zero half-life is not a meaningful freshness bound.
#:
#: ``STEP_RANGE`` is the range the step must fall inside ON ITS OWN,
#: exactly as the design's configuration table states it: ``(0, 0.20]``.
#: It is NOT the cap that decides whether a step is usable: a step also
#: has to fit inside the interval it moves in, which is
#: ``(0, max_weight - min_weight]`` and depends on the configured
#: bounds. The two are checked separately, and a step that satisfies the
#: first but not the second is refused by the consistency check, not by
#: this one.
MIN_WEIGHT_RANGE = (Decimal("0.05"), Decimal("1.00"))
MAX_WEIGHT_RANGE = (Decimal("0.80"), Decimal("1.25"))
STEP_RANGE = (Decimal("0"), Decimal("0.20"))
DECAY_HALFLIFE_DAYS_RANGE = (0, 3650)
MAX_PER_DAY_RANGE = (1, 100)
SIGNAL_COOLDOWN_SECONDS_RANGE = (0, 86400)

#: Which integer ranges include their lower bound. The half-life range
#: is open at zero (a zero half-life never ages); the cooldown and the
#: daily cap are closed (a zero cooldown means "no cooldown", and a
#: daily cap of zero would refuse every transition forever).
_INT_RANGE_LOWER_BOUND_INCLUDED = {
    "decay_halflife_days": False,
    "max_per_day": True,
    "signal_cooldown_seconds": True,
}
#: The accepted feature modes.
MODE_OFF = "off"
MODE_ON = "on"
MODE_REQUIRED = "required"
MODES = (MODE_OFF, MODE_ON, MODE_REQUIRED)

#: The setting names, in the order the configuration table lists them.
_SETTING_NAMES = (
    "enabled",
    "min_weight",
    "max_weight",
    "default_weight",
    "step",
    "decay_halflife_days",
    "max_per_day",
    "signal_cooldown_seconds",
)


@dataclass(frozen=True)
class RetrievalWeightConfig:
    """The resolved retrieval-weight configuration.

    Frozen: the rules treat it as the immutable policy a transition is
    judged against, and a caller that could mutate the bounds mid-check
    could make two transitions in one transaction disagree about the
    interval they were both accepted against.
    """

    enabled: str
    min_weight: Decimal
    max_weight: Decimal
    default_weight: Decimal
    step: Decimal
    decay_halflife_days: int
    max_per_day: int
    signal_cooldown_seconds: int
    #: True when a configured value was refused and the documented
    #: default took its place. A caller that wants to surface the
    #: mistake -- a health report, a startup summary -- reads this
    #: instead of parsing the log. It is False for a configuration that
    #: was accepted as written.
    fell_back_to_defaults: bool = False

    @property
    def is_enabled(self) -> bool:
        """True when the feature may write transitions (``on``/``required``)."""
        return self.enabled in (MODE_ON, MODE_REQUIRED)

    @property
    def is_required(self) -> bool:
        """True when a failed transition must roll back rather than degrade."""
        return self.enabled == MODE_REQUIRED


def _bounded_decimal_text(raw: Optional[str]) -> Optional[str]:
    """Return ``raw`` when its text fits the documented weight bounds.

    The bounds live in the leaf module
    :mod:`mnemos.domain.retrieval_weight.limits` -- the same constants
    the rules enforce at their own entry -- so the loader refuses a
    value BEFORE any ``Decimal`` construction, comparison or
    ``quantize`` runs. A value past either bound is not a weight the
    canonical form can carry on any engine: in the default 28-digit
    decimal context, ``Decimal('9' * 25).quantize(...)`` raises
    ``InvalidOperation`` because the result would carry 29 significant
    digits, and the same happens for every longer text. Refusing the
    text here keeps the loader's contract -- an invalid configuration
    fails soft, with the one warning and the documented default -- and
    no ``decimal`` exception can escape the loader.

    The check is on the RAW text length and the integer-digit count of
    the value as written, before parsing: ``len(text)`` against
    :data:`MAX_WEIGHT_TEXT_LENGTH`, and the number of digits ahead of
    the decimal point (or of the whole integer) against
    :data:`MAX_WEIGHT_INTEGER_DIGITS`. A value that fits both bounds is
    carried through for the parser proper.

    ``None`` means "not within the bounds" -- the caller refuses it
    with the same warning it uses for any other invalid text. An empty
    or whitespace-only value is NOT a refusal here: the parser treats
    it as "not configured" and takes the default silently, so the
    empty string is carried through unchanged.
    """
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return ""
    if len(text) > MAX_WEIGHT_TEXT_LENGTH:
        return None
    integer_part = text.lstrip("-").split(".", 1)[0]
    if len(integer_part) > MAX_WEIGHT_INTEGER_DIGITS:
        return None
    return text


#: The extra precision the loader's quantize context carries beyond the
#: integer-digit bound, for the fraction of the widest accepted text.
_FRACTION_GUARD_DIGITS = MAX_WEIGHT_TEXT_LENGTH


def _quantize_at_scale(value: Decimal) -> Optional[Decimal]:
    """Quantize ``value`` to the canonical scale, or ``None`` if it cannot.

    The quantize runs in a local context wide enough for the widest
    accepted operand (:data:`MAX_WEIGHT_INTEGER_DIGITS` integer digits
    plus the fraction), so a bounded value quantizes exactly and no
    ``decimal.InvalidOperation`` can escape the loader. A value that
    still cannot be quantized -- one the bounds let through but the
    canonical scale cannot hold -- is reported as ``None`` and the
    caller treats it as a refusal, because the loader's contract is
    that no ``decimal`` exception propagates.
    """
    try:
        with localcontext() as ctx:
            ctx.prec = MAX_WEIGHT_INTEGER_DIGITS + _FRACTION_GUARD_DIGITS
            return value.quantize(WEIGHT_SCALE, rounding=ROUND_HALF_EVEN)
    except Exception:  # pragma: no cover - defensive: the bounds make this unreachable
        return None


def quantize_weight(value: Decimal) -> Decimal:
    """Return ``value`` at the canonical four-decimal-place scale.

    ``ROUND_HALF_EVEN`` is used because it is the rounding mode Python's
    ``decimal`` module uses by default and the one an operator's own
    tooling is most likely to reproduce; the important property is that
    it is ONE mode applied on EVERY engine, which is what the design
    requires ("round the candidate to exactly four decimal places using
    the same rounding mode on every engine").
    """
    return value.quantize(WEIGHT_SCALE, rounding=ROUND_HALF_EVEN)


#: The result of a refused parse: the sentinel says "this value was
#: refused and the documented default took its place", so the caller can
#: set ``fell_back_to_defaults`` without re-deriving the refusal.
#:
#: A parse that succeeds returns the parsed value. A parse that is
#: refused -- a value past the documented bound, unparsable, non-finite,
#: or carrying more decimal places than the canonical scale -- returns
#: the SENTINEL, which the caller reads as "the documented default took
#: its place" and turns into ``fell_back_to_defaults``. The refused
#: value itself never reaches the configuration: the caller applies the
#: documented default whenever it sees the sentinel.
#:
#: A parse that is handed ``None`` or an empty string returns the default
#: WITHOUT the sentinel, because an empty value means "not configured"
#: (the accessors return the empty string when the variable is unset),
#: not a mistake.
class _RefusedParse:
    """The sentinel a refused parse returns in place of a parsed value."""

    __slots__ = ()


_REFUSED = _RefusedParse()


def _parse_decimal(raw: Optional[str], default: Decimal, *, name: str, source: str = "environment"):
    """Parse a decimal setting, falling back to ``default`` on any refusal.

    An empty string means "not configured" (the accessor returns the
    empty string when the variable is unset), so it takes the default
    silently. A value that is present but cannot be carried in the
    canonical form is an operator mistake: it warns, takes the default, and
    returns the :data:`_REFUSED` sentinel so the caller can set
    ``fell_back_to_defaults``.

    Fail-soft contract: EVERY refusal path in this function -- the bound
    check, the fixed-point pattern, the finite check, and the canonical
    scale check -- warns once and returns the :data:`_REFUSED` sentinel.
    The sentinel is the signal that the documented ``default`` took the
    refused value's place: the caller reads it, applies ``default``, and
    sets ``fell_back_to_defaults``. The refused value itself is never
    returned and never reaches the configuration. A caller that hands a
    bound-violating, unparsable, non-finite, or over-precise value to
    this function always ends up with the documented default in the
    resolved configuration -- never an exception, and never the sentinel
    itself.

    The refusal is strict on purpose. ``Decimal`` accepts far more than
    the canonical fixed-point form the design pins -- ``NaN``,
    ``Infinity``, ``sNaN``, the exponent form ``1e999``, the hex literal
    ``0x10``, non-ASCII digits -- and a value the canonical form cannot
    carry is a value the policy cannot hold. NaN and Infinity parse
    without raising, so catching ``InvalidOperation`` alone is not enough:
    every non-finite and every unparsable value is refused here, the
    documented default takes its place, and no exception escapes.

    The accepted TEXT LENGTH and the INTEGER-DIGIT COUNT are bounded
    BEFORE any ``Decimal`` arithmetic runs, against the same documented
    constants the rules enforce at their entry
    (:data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_TEXT_LENGTH`
    and
    :data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_INTEGER_DIGITS`).
    A value past either bound is not a weight the canonical form can
    carry on any engine -- in the default 28-digit context, quantizing
    even a 25-digit integer raises ``InvalidOperation`` -- so it is
    refused here with the same one warning and the documented default,
    and the quantize-and-compare below runs in a local context wide
    enough for the widest bounded value, with the comparison itself
    wrapped so no ``decimal`` exception can escape the loader.

    A value that carries MORE decimal places than the canonical scale is
    also refused rather than silently rounded: ``0.12345`` is a bound the
    policy cannot express, and rounding it would make the configured bound
    differ from the one the operator wrote. The settings section and
    ``config.toml.example`` both promise that such a value is refused, so
    the loader refuses it too.

    A value whose magnitude is too large for the canonical four-decimal
    form -- one whose four-decimal quantization would carry more digits
    than the decimal context precision allows -- is refused as well. The
    bounds above already refuse every such value before any decimal
    arithmetic runs, and the quantization itself is guarded so no
    ``decimal.InvalidOperation`` can escape either; either way the value
    comes back as the same warn-and-fall-back refusal, so no exception
    may escape, or a long numeric text would break the fail-soft contract
    this loader exists to keep.

    The warning shows the RAW text the operator wrote, not a value this
    module derived from it. "MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY=999999
    is not an integer" is actionable; a re-rendered number is not, and a
    number that was parsed successfully but failed a RANGE check has to
    show the operator's own text as well.
    """
    if raw is None:
        return default
    bounded_text = _bounded_decimal_text(raw)
    if bounded_text is None:
        logger.warning(
            "%s: %s=%r is longer than the documented bound of %d characters "
            "or carries more than %d integer digits; using the default %s.",
            source,
            name,
            raw,
            MAX_WEIGHT_TEXT_LENGTH,
            MAX_WEIGHT_INTEGER_DIGITS,
            default,
        )
        # Fail soft: the documented default takes its place, and the
        # sentinel flags the refusal so the caller sets
        # ``fell_back_to_defaults``. The refused value never reaches the
        # configuration -- the default does.
        return _REFUSED
    text = bounded_text
    if not text:
        return default
    if not _DECIMAL_TEXT_PATTERN.fullmatch(text):
        logger.warning(
            "%s: %s=%r is not a fixed-point decimal number; using the default %s.",
            source,
            name,
            raw,
            default,
        )
        return _REFUSED
    decimal_value = Decimal(text)
    if not decimal_value.is_finite():
        logger.warning(
            "%s: %s=%r is not a finite decimal number; using the default %s.",
            source,
            name,
            raw,
            default,
        )
        return _REFUSED
    # A value that carries more decimal places than the canonical scale is
    # refused rather than rounded. The check is exact: the value must equal
    # its own four-decimal quantization. A value that does not is a value
    # the canonical form cannot carry, and rounding it would make the
    # configured bound differ from the one the operator wrote.
    # The quantize and the comparison are wrapped so no decimal exception
    # can escape the loader: the bounds above already refuse every value
    # the default context cannot quantize, and the quantize itself runs in
    # a local context wide enough for the widest bounded value, so the
    # except arm is a defensive guard, not a normal path. A value whose
    # four-decimal quantization would carry more digits than the decimal
    # context precision allows is beyond the magnitude the canonical form
    # can hold, so it is refused here exactly like an over-precise one:
    # the exception must not escape, or the fail-soft contract breaks for
    # long numeric text.
    quantized = _quantize_at_scale(decimal_value)
    if quantized is None or decimal_value != quantized:
        logger.warning(
            "%s: %s=%r carries more than the canonical %d decimal places; using the default %s.",
            source,
            name,
            raw,
            WEIGHT_SCALE_DECIMALS,
            default,
        )
        return _REFUSED
    return quantized


def _parse_int(raw: Optional[str], default: int, *, name: str, source: str = "environment"):
    """Parse an integer setting, falling back to ``default`` on any refusal.

    The RANGE of an integer setting is checked by the caller, against
    the RAW text, so a value that is out of range is reported with the
    digits the operator typed rather than with a number this module
    re-rendered. Parsing here answers only "is this a whole number?".

    The documented integer-digit bound (:data:`MAX_WEIGHT_INTEGER_DIGITS`)
    is applied to the MAGNITUDE of the parsed whole number -- the same
    measure the decimal parser uses -- so a configured whole number is
    never carried past the bound the design pins for every number in
    this feature, whatever its spelling.

    The refusal is strict on purpose. ``int()`` accepts non-ASCII decimal
    digits, digit-grouping underscores and a leading plus, so a value like
    ``'٣٠'`` or ``'1_0'`` would otherwise parse as a whole number the
    operator never wrote. Only plain ASCII digits (with an optional single
    leading minus) are a whole number here; everything else is refused and
    the documented default takes its place, with the :data:`_REFUSED`
    sentinel so the caller can set ``fell_back_to_defaults``.

    Fail-soft contract: every refusal path in this function -- the text
    bound, the whole-number pattern, the ``int()`` conversion guard --
    warns once and returns the :data:`_REFUSED` sentinel, which the
    caller reads as "the documented ``default`` took the refused value's
    place". The refused value is never returned and never reaches the
    configuration.

    The TEXT LENGTH is bounded before ``int()`` runs, against the same
    documented weight-text bound the decimal parser enforces
    (:data:`~mnemos.domain.retrieval_weight.limits.MAX_WEIGHT_TEXT_LENGTH`).
    ``int()`` refuses a string past CPython's 4300-digit conversion limit
    with a ``ValueError`` of its own, which would escape the loader and
    break the documented contract that an invalid configuration fails
    soft; the bound refuses such a value here with the loader's own one
    warning and the documented default instead. A plain-ASCII value
    inside the bound is still converted under a ``ValueError`` guard, so
    no conversion failure can escape either -- a defensive guard, not a
    normal path.
    """
    if raw is None:
        return default
    text = raw.strip()
    if not text:
        return default
    if len(text) > MAX_WEIGHT_TEXT_LENGTH:
        logger.warning(
            "%s: %s=%r is longer than the documented bound of %d characters; using the default %s.",
            source,
            name,
            raw,
            MAX_WEIGHT_TEXT_LENGTH,
            default,
        )
        return _REFUSED
    if not _INTEGER_TEXT_PATTERN.fullmatch(text):
        logger.warning(
            "%s: %s=%r is not a whole number; using the default %s.",
            source,
            name,
            raw,
            default,
        )
        return _REFUSED
    # The same documented integer-digit bound as the decimal parser,
    # measured the same way: ``Decimal(text).adjusted()`` is the power
    # of ten of the largest digit, so the bound restricts the MAGNITUDE
    # of the configured whole number, exactly as it restricts the
    # magnitude of a configured weight -- not the length of its text.
    # The text has already been checked to be plain ASCII digits with an
    # optional single leading minus (the pattern above), so the parse
    # here cannot raise and the count cannot be skewed by separators or
    # surrounding whitespace. The bound is generous enough that no
    # documented default or range ever meets it; a value past it is a
    # value the canonical form cannot carry, refused like every other
    # refusal.
    if Decimal(text).adjusted() >= MAX_WEIGHT_INTEGER_DIGITS:
        logger.warning(
            "%s: %s=%r carries more than %d integer digits; using the default %s.",
            source,
            name,
            raw,
            MAX_WEIGHT_INTEGER_DIGITS,
            default,
        )
        return _REFUSED
    # A plain-ASCII value inside the bound is still converted under a
    # ``ValueError`` guard, so no conversion failure can escape either --
    # a defensive guard, not a normal path: the bound above already
    # refuses every magnitude the canonical form cannot carry.
    try:
        return int(text)
    except ValueError:
        logger.warning(
            "%s: %s=%r is a whole number too long to carry; using the default %s.",
            source,
            name,
            raw,
            default,
        )
        return _REFUSED


def _parse_mode(raw: Optional[str], *, source: str = "environment") -> tuple[str, bool]:
    """Normalise the feature mode, reporting whether the raw text was refused.

    The accepted spellings are the design's vocabulary -- ``off``,
    ``on`` and ``required``, case-insensitive after strip -- and
    NOTHING else. A boolean or integer spelling (``true``, ``1``,
    ``yes``, ``enabled``, ...) is NOT a mode: the design's switch is a
    three-value vocabulary, and a stray ``true`` must not silently
    enable a weight-changing feature. An unknown spelling warns and
    falls back to ``off`` -- the safe direction, because the feature is
    off by default -- and the second element of the pair says the raw
    text was REFUSED, so the caller sets ``fell_back_to_defaults`` like
    every other refused setting kind.

    An empty or absent value is "not configured", not a refusal: it
    takes the documented default ``off`` silently, with the refusal
    element ``False``, because the accessors return the empty string
    when a variable is unset.

    The normalisation lives in one place so the file spelling, the
    environment spelling and the ``mnemos.core.config`` normaliser
    cannot disagree about what ``on`` means.
    """
    if raw is None:
        return MODE_OFF, False
    text = raw.strip().lower()
    if not text:
        return MODE_OFF, False
    if text == MODE_OFF:
        return MODE_OFF, False
    if text == MODE_ON:
        return MODE_ON, False
    if text == MODE_REQUIRED:
        return MODE_REQUIRED, False
    logger.warning(
        "%s: MNEMOS_RETRIEVAL_WEIGHT_ENABLED=%r is not a known mode; using 'off'. Accepted values: %s, %s, %s.",
        source,
        raw,
        MODE_OFF,
        MODE_ON,
        MODE_REQUIRED,
    )
    return MODE_OFF, True


def _in_range(value: Decimal, bounds: tuple[Decimal, Decimal]) -> bool:
    low, high = bounds
    return low <= value <= high


def _in_int_range(value: int, bounds: tuple[int, int], *, name: str) -> bool:
    """True when the value is inside an INTEGER range.

    Whether the lower bound is included depends on the setting: the
    half-life is open at zero (a zero half-life never ages), while the
    cooldown and the daily cap are closed (a zero cooldown means "no
    cooldown").
    """
    low, high = bounds
    if _INT_RANGE_LOWER_BOUND_INCLUDED.get(name, True):
        return low <= value <= high
    return low < value <= high


def _resolve_sources() -> tuple[dict[str, str], dict[str, str]]:
    """Return the ``(environment, settings)`` views of the configuration.

    The environment view comes from the ``mnemos.core.config`` accessors
    (the env-discipline chokepoint) and carries ONLY the variables the
    operator actually set. That matters for precedence: the settings
    section always has a value (the documented default), so if the
    environment view carried the default too, the file could never win
    for a setting the environment does not mention.

    The feature MODE is read as the RAW text the environment carries,
    not through ``retrieval_weight_mode()``: the mode is normalised and
    refused HERE, in the domain loader, so a spelling outside the
    design's vocabulary (``true``, ``1``, ``sometimes``, ...) warns once,
    falls back to ``off``, and sets ``fell_back_to_defaults`` like every
    other refused setting kind. Reading the already-normalised mode
    instead would hide the refusal from the loader: the normaliser would
    have warned and returned ``off``, and the loader could not tell an
    accepted ``off`` from a refused one. The mode is reported only when
    the environment actually names it; the file's own spelling is
    normalised by the same parser.

    The settings view comes from the ``[retrieval_weight]`` table of
    ``config.toml`` through the settings object, so a deployment can
    configure the feature in the file it already uses for everything
    else.
    """
    env: dict[str, str] = {}
    raw_enabled = core_config.runtime_env_value_stripped("MNEMOS_RETRIEVAL_WEIGHT_ENABLED")
    if raw_enabled:
        env["enabled"] = raw_enabled
    for name, accessor in (
        ("min_weight", core_config.retrieval_weight_min_env),
        ("max_weight", core_config.retrieval_weight_max_env),
        ("default_weight", core_config.retrieval_weight_default_env),
        ("step", core_config.retrieval_weight_step_env),
        ("decay_halflife_days", core_config.retrieval_weight_decay_halflife_days_env),
        ("max_per_day", core_config.retrieval_weight_max_per_day_env),
        ("signal_cooldown_seconds", core_config.retrieval_weight_signal_cooldown_seconds_env),
    ):
        value = accessor()
        if value:
            env[name] = value

    settings: dict[str, str] = {}
    try:
        section = core_config.get_settings().retrieval_weight
    except Exception:  # pragma: no cover - defensive: a broken settings build must not crash the feature
        logger.warning(
            "Could not read the retrieval-weight settings section; using the environment and defaults.", exc_info=True
        )
        return env, settings
    for name in _SETTING_NAMES:
        value = getattr(section, name, None)
        if value is None:
            continue
        settings[name] = str(value)
    return env, settings


def _pick(env: Mapping[str, str], settings: Mapping[str, str], name: str) -> Optional[str]:
    """Return the effective raw value for ``name`` and where it came from.

    The environment wins over the file. An environment value that is
    present but EMPTY is treated as "not configured" (the accessors
    return the empty string for an unset variable), so an operator who
    exports the variable empty does not shadow a value in the file with
    nothing.

    The second element of the pair names the SOURCE, because a warning
    about a bad value has to say WHERE the operator put it: "the
    environment said 999999" and "config.toml said 999999" are different
    mistakes with different fixes.
    """
    env_value = (env.get(name) or "").strip()
    if env_value:
        return env_value, "environment"
    setting_value = (settings.get(name) or "").strip()
    if setting_value:
        return setting_value, "config.toml"
    return None, "default"


def load_retrieval_weight_config(
    env: Optional[Mapping[str, str]] = None,
    settings: Optional[Mapping[str, str]] = None,
) -> RetrievalWeightConfig:
    """Resolve the configuration from the environment and the settings file.

    ``env`` and ``settings`` are optional overrides of the two sources,
    which is what makes the parser testable without touching the process
    environment or the settings singleton.

    The resolution is deliberate about what an invalid value means:

    * a value outside its documented range warns and falls back to the
      DEFAULT for that setting;
    * a set of values that cannot hold together (the default outside
      ``[MIN, MAX]``, or a step larger than the interval it has to fit
      in) warns and falls back to the documented default SET, so the
      result is always internally consistent.

    The alternative -- keeping the individually valid parts of a broken
    set -- would produce a configuration the rules cannot enforce: a
    default outside the interval, or a step that can jump the whole
    interval in one move.
    """
    if env is None or settings is None:
        resolved_env, resolved_settings = _resolve_sources()
        if env is None:
            env = resolved_env
        if settings is None:
            settings = resolved_settings

    mode_raw, mode_source = _pick(env, settings, "enabled")
    mode, mode_refused = _parse_mode(mode_raw, source=mode_source)

    fell_back = mode_refused

    min_raw, min_source = _pick(env, settings, "min_weight")
    min_parsed = _parse_decimal(min_raw, DEFAULT_MIN_WEIGHT, name="MNEMOS_RETRIEVAL_WEIGHT_MIN", source=min_source)
    if isinstance(min_parsed, _RefusedParse):
        min_weight = DEFAULT_MIN_WEIGHT
        fell_back = True
    else:
        min_weight = min_parsed
    max_raw, max_source = _pick(env, settings, "max_weight")
    max_parsed = _parse_decimal(max_raw, DEFAULT_MAX_WEIGHT, name="MNEMOS_RETRIEVAL_WEIGHT_MAX", source=max_source)
    if isinstance(max_parsed, _RefusedParse):
        max_weight = DEFAULT_MAX_WEIGHT
        fell_back = True
    else:
        max_weight = max_parsed
    default_raw, default_source = _pick(env, settings, "default_weight")
    default_parsed = _parse_decimal(
        default_raw, DEFAULT_WEIGHT, name="MNEMOS_RETRIEVAL_WEIGHT_DEFAULT", source=default_source
    )
    if isinstance(default_parsed, _RefusedParse):
        default_weight = DEFAULT_WEIGHT
        fell_back = True
    else:
        default_weight = default_parsed
    step_raw, step_source = _pick(env, settings, "step")
    step_parsed = _parse_decimal(step_raw, DEFAULT_STEP, name="MNEMOS_RETRIEVAL_WEIGHT_STEP", source=step_source)
    if isinstance(step_parsed, _RefusedParse):
        step = DEFAULT_STEP
        fell_back = True
    else:
        step = step_parsed

    half_life_raw, half_life_source = _pick(env, settings, "decay_halflife_days")
    half_life_parsed = _parse_int(
        half_life_raw,
        DEFAULT_DECAY_HALFLIFE_DAYS,
        name="MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS",
        source=half_life_source,
    )
    if isinstance(half_life_parsed, _RefusedParse):
        decay_halflife_days = DEFAULT_DECAY_HALFLIFE_DAYS
        fell_back = True
    else:
        decay_halflife_days = half_life_parsed
    per_day_raw, per_day_source = _pick(env, settings, "max_per_day")
    per_day_parsed = _parse_int(
        per_day_raw,
        DEFAULT_MAX_PER_DAY,
        name="MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY",
        source=per_day_source,
    )
    if isinstance(per_day_parsed, _RefusedParse):
        max_per_day = DEFAULT_MAX_PER_DAY
        fell_back = True
    else:
        max_per_day = per_day_parsed
    cooldown_raw, cooldown_source = _pick(env, settings, "signal_cooldown_seconds")
    cooldown_parsed = _parse_int(
        cooldown_raw,
        DEFAULT_SIGNAL_COOLDOWN_SECONDS,
        name="MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS",
        source=cooldown_source,
    )
    if isinstance(cooldown_parsed, _RefusedParse):
        signal_cooldown_seconds = DEFAULT_SIGNAL_COOLDOWN_SECONDS
        fell_back = True
    else:
        signal_cooldown_seconds = cooldown_parsed

    if not _in_range(min_weight, MIN_WEIGHT_RANGE):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_MIN=%s is outside the allowed range [%s, %s]; using the default %s.",
            min_source,
            min_raw,
            MIN_WEIGHT_RANGE[0],
            MIN_WEIGHT_RANGE[1],
            DEFAULT_MIN_WEIGHT,
        )
        min_weight = DEFAULT_MIN_WEIGHT
        fell_back = True

    if not _in_range(max_weight, MAX_WEIGHT_RANGE):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_MAX=%s is outside the allowed range [%s, %s]; using the default %s.",
            max_source,
            max_raw,
            MAX_WEIGHT_RANGE[0],
            MAX_WEIGHT_RANGE[1],
            DEFAULT_MAX_WEIGHT,
        )
        max_weight = DEFAULT_MAX_WEIGHT
        fell_back = True

    # The step range is OPEN at zero, exactly as the design's table
    # states it: ``(0, 0.20]``. A zero step is out of the range and falls
    # back to the documented default step HERE, per setting -- it must not
    # reach the set-wide consistency check below, which would then discard
    # the valid min/max/default weights as well. The consistency check is
    # for a set that cannot hold together, not for one setting that is out
    # of its own range.
    if not (STEP_RANGE[0] < step <= STEP_RANGE[1]):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_STEP=%s is outside the allowed range (%s, %s]; using the default %s.",
            step_source,
            step_raw,
            STEP_RANGE[0],
            STEP_RANGE[1],
            DEFAULT_STEP,
        )
        step = DEFAULT_STEP
        fell_back = True

    if not _in_int_range(decay_halflife_days, DECAY_HALFLIFE_DAYS_RANGE, name="decay_halflife_days"):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS=%s is outside the allowed range (%d, %d]; "
            "using the default %s.",
            half_life_source,
            half_life_raw,
            DECAY_HALFLIFE_DAYS_RANGE[0],
            DECAY_HALFLIFE_DAYS_RANGE[1],
            DEFAULT_DECAY_HALFLIFE_DAYS,
        )
        decay_halflife_days = DEFAULT_DECAY_HALFLIFE_DAYS
        fell_back = True

    if not _in_int_range(max_per_day, MAX_PER_DAY_RANGE, name="max_per_day"):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY=%s is outside the allowed range [%d, %d]; using the default %s.",
            per_day_source,
            per_day_raw,
            MAX_PER_DAY_RANGE[0],
            MAX_PER_DAY_RANGE[1],
            DEFAULT_MAX_PER_DAY,
        )
        max_per_day = DEFAULT_MAX_PER_DAY
        fell_back = True

    if not _in_int_range(signal_cooldown_seconds, SIGNAL_COOLDOWN_SECONDS_RANGE, name="signal_cooldown_seconds"):
        logger.warning(
            "%s: MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS=%s is outside the allowed range [%d, %d]; "
            "using the default %s.",
            cooldown_source,
            cooldown_raw,
            SIGNAL_COOLDOWN_SECONDS_RANGE[0],
            SIGNAL_COOLDOWN_SECONDS_RANGE[1],
            DEFAULT_SIGNAL_COOLDOWN_SECONDS,
        )
        signal_cooldown_seconds = DEFAULT_SIGNAL_COOLDOWN_SECONDS
        fell_back = True

    # The default has to sit inside the interval, and the step has to fit
    # inside the interval. A set that cannot hold together is replaced by
    # the documented defaults as a SET, so the resolved configuration is
    # always one the rules can enforce.
    if not (min_weight <= default_weight <= max_weight):
        logger.warning(
            "Retrieval weight configuration is inconsistent: the default %s is outside [%s, %s]. "
            "Using the documented defaults for every weight setting.",
            default_weight,
            min_weight,
            max_weight,
        )
        min_weight = DEFAULT_MIN_WEIGHT
        max_weight = DEFAULT_MAX_WEIGHT
        default_weight = DEFAULT_WEIGHT
        fell_back = True

    if not (Decimal("0") < step <= (max_weight - min_weight)):
        logger.warning(
            "Retrieval weight configuration is inconsistent: the step %s does not fit in the interval [%s, %s]. "
            "Using the documented defaults for every weight setting.",
            step,
            min_weight,
            max_weight,
        )
        min_weight = DEFAULT_MIN_WEIGHT
        max_weight = DEFAULT_MAX_WEIGHT
        default_weight = DEFAULT_WEIGHT
        step = DEFAULT_STEP
        fell_back = True

    return RetrievalWeightConfig(
        enabled=mode,
        min_weight=min_weight,
        max_weight=max_weight,
        default_weight=default_weight,
        step=step,
        decay_halflife_days=decay_halflife_days,
        max_per_day=max_per_day,
        signal_cooldown_seconds=signal_cooldown_seconds,
        fell_back_to_defaults=fell_back,
    )


def get_retrieval_weight_config() -> RetrievalWeightConfig:
    """Return the live configuration, read from the environment and the file.

    Read live, like the audit-chain mode: the feature switch is an
    operator control whose documented contract is that it takes effect
    without a restart, and a cached copy would keep answering for the
    configuration the process started with.
    """
    return load_retrieval_weight_config()
