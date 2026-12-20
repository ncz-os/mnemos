"""A small, deterministic token estimator — no network, no tokenizer library.

MNEMOS budgets compiled-record reads in tokens (``docs/PINAKES.md`` roadmap,
the tiered read verb). The estimate must never depend on which engine holds
the rows, on a live tokenizer download, or on a model-specific vocabulary:
the same text must count the same tokens everywhere, always, so a budget
decision is reproducible and an offline deployment works identically.

The estimator counts ASCII words and CJK characters, which covers the two
script families the corpus actually carries:

* an ASCII run (letters, digits, ``_``) is one token — ``mnemos``, ``v2``,
  ``onboarding``;
* any other non-whitespace, non-CJK run (punctuation groups, symbol runs)
  is one token as well — ``--`` and ``[REDACTED]`` are single tokens;
* each CJK character (CJK ideographs, kana, Hangul, CJK punctuation) is one
  token — these scripts carry no spaces, so per-character counting is the
  standard deterministic proxy;
* whitespace separates runs and is not counted.

The result is an estimate, not a model's token count; it is deterministic
(the same input always yields the same number), engine-neutral (pure
function of the text), and cheap (one pass, no allocation beyond the
token runs it counts). Callers that need a model-exact count bring their
own tokenizer; nothing here claims to be one.
"""

from __future__ import annotations

#: One token per character for these script families: they carry no spaces,
#: so a per-character count is the deterministic proxy every tokenizer
#: family effectively applies. Ranges cover CJK ideographs (basic and
#: extension A), kana, Hangul, and CJK punctuation/symbols.
_CJK_RANGES: tuple[tuple[int, int], ...] = (
    (0x1100, 0x11FF),  # Hangul Jamo
    (0x2E80, 0x303E),  # CJK radicals, Kangxi radicals, CJK symbols
    (0x3041, 0x309F),  # Hiragana, Katakana
    (0x30A0, 0x30FF),  # Katakana phonetic extensions, halfwidth forms
    (0x3400, 0x4DBF),  # CJK Unified Ideographs Extension A
    (0x4E00, 0x9FFF),  # CJK Unified Ideographs
    (0xAC00, 0xD7AF),  # Hangul syllables
    (0xF900, 0xFAFF),  # CJK Compatibility Ideographs
)


def _is_cjk(char: str) -> bool:
    code = ord(char)
    return any(low <= code <= high for low, high in _CJK_RANGES)


def estimate_tokens(text: str) -> int:
    """Return the estimated token count of ``text``.

    Deterministic and engine-neutral: a pure function of the text with no
    network, no tokenizer library and no per-engine behavior. See the module
    docstring for the counting rule. An empty or ``None`` text counts zero.
    """
    if not text:
        return 0
    count = 0
    in_word = False
    in_punct = False
    for char in text:
        if char.isspace():
            # A separator ends both the run before it: a word run and a
            # punctuation run are each one token, flushed here when the
            # run ends.
            if in_word:
                count += 1
                in_word = False
            if in_punct:
                count += 1
                in_punct = False
            continue
        if _is_cjk(char):
            # A CJK character is always its own token; it never merges into
            # an adjacent ASCII run, and it ends any run in progress.
            if in_word:
                count += 1
                in_word = False
            if in_punct:
                count += 1
                in_punct = False
            count += 1
            continue
        if char.isalnum() or char == "_":
            # A word character starts a word run: any punctuation run in
            # progress ended here and is flushed before the new run opens.
            if in_punct:
                count += 1
                in_punct = False
            in_word = True
            continue
        # Punctuation / symbol: the first character of a run ends any word
        # run in progress (flushed here — the word is its own token); the
        # run then counts as ONE token no matter how many characters it
        # carries, and is flushed when the run ends.
        if in_word:
            count += 1
            in_word = False
        in_punct = True
    # Runs that reach the end of the text without a separator are still
    # tokens — flush whatever is in progress.
    if in_word:
        count += 1
    if in_punct:
        count += 1
    return count


__all__ = ["estimate_tokens"]
