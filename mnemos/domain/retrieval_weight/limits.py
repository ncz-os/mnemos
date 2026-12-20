"""The documented bounds on the text a retrieval-weight entry point parses.

This module is a LEAF: it imports nothing from the rest of the package
(no intra-package import at all), so every other module in
``mnemos.domain.retrieval_weight`` -- and ``mnemos.core.config``, which
reads the bounds to refuse a value BEFORE it does any decimal
arithmetic -- can import from here without any risk of an import cycle.

The two constants below are the contract the rest of the feature is
built on:

* :data:`MAX_WEIGHT_TEXT_LENGTH` -- the longest weight TEXT accepted;
* :data:`MAX_WEIGHT_INTEGER_DIGITS` -- the most INTEGER DIGITS a weight
  may carry.

Both bounds are enforced BEFORE any ``Decimal`` construction, comparison
or ``quantize`` call, so a value past either bound never reaches the
decimal module: it is refused as invalid (the configuration loader falls
back with its one warning and ``fell_back_to_defaults`` set, the rules
return their typed refusal) instead of raising a ``decimal`` exception
that would propagate into the caller's transaction.
"""

from __future__ import annotations

#: The longest weight TEXT this build accepts, in characters.
#:
#: The canonical form is a fixed-point string with exactly four decimal
#: places, and every weight the policy can name is a handful of
#: characters: the widest storage form the design names for a weight
#: column (a ``NUMERIC(6,4)``-style type on every engine) holds at most
#: ``-99.9999``, and the policy's own maximum weight is ``1.25``. The
#: bound is therefore set far above any weight a legitimate caller can
#: carry -- so no policy value ever meets it -- while still bounding the
#: text the entry point will parse at all. A weight that arrives as a
#: megabyte of digits is not a weight the canonical form can hold, and
#: it is refused with a typed refusal rather than parsed into a decimal
#: the rest of the rules cannot quantify.
MAX_WEIGHT_TEXT_LENGTH = 32

#: The most INTEGER DIGITS a weight may carry.
#:
#: The same reasoning as the text bound: the design's storage form holds
#: two integer digits, the policy's largest weight is ``1.25``, and the
#: default decimal context quantizes to four decimal places safely only
#: while the result fits the context's precision. A value past this many
#: integer digits is not a weight the canonical form can carry on any
#: engine, so it is refused at the entry rather than quantized into an
#: ``InvalidOperation`` or an ``Overflow`` that would propagate into the
#: caller's transaction.
MAX_WEIGHT_INTEGER_DIGITS = 12

#: The magnitude at which an integer weight is past :data:`MAX_WEIGHT_INTEGER_DIGITS`.
MAX_INTEGER_MAGNITUDE = 10**MAX_WEIGHT_INTEGER_DIGITS

__all__ = [
    "MAX_INTEGER_MAGNITUDE",
    "MAX_WEIGHT_INTEGER_DIGITS",
    "MAX_WEIGHT_TEXT_LENGTH",
]
