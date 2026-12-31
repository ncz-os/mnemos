"""Credential-shape detection for the secret-vault classifier.

Release-blocking UAT (2026-06-13): GitHub/GitLab PATs and other
secrets were surfacing in normal/semantic search. The vault model
(operator-approved) isolates credential-class memories into a
dedicated ``namespace="vault"`` that the default read path excludes.

This module is the *detector*: given memory content it decides
whether the content is

  * VAULT      — clearly a credential carrier (a PAT, a private key,
                 ``api_key = sk-...``). The whole memory is moved into
                 the vault namespace and excluded from default search.
  * REDACT     — an incidental secret span inside otherwise-useful
                 prose (e.g. a doctrine note that quotes one token).
                 The memory stays in its namespace; the matched span
                 is masked on the default retrieval path.
  * CLEAN      — nothing credential-shaped.

Conservatism is deliberate. A 40-hex git SHA in prose, a UUID, or a
``token`` word with no value attached must NOT vault a legitimate
memory. High-confidence shapes (provider-prefixed keys, PEM blocks,
AWS access keys, Stripe ``sk_live_``/``rk_live_`` keys, JWTs) are treated
as VAULT; the generic ``key/secret/password = <value>`` assignment is
treated as VAULT only when the value itself looks secret-grade, otherwise
REDACT.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, List, Mapping, Sequence, Tuple

from mnemos.core.json_depth import load_stored_json, names_json_marker
from mnemos.core.stored_metadata import UNREADABLE_METADATA, read_metadata

VAULT_NAMESPACE = "vault"

#: Metadata marker a vaulted memory keeps when it lives outside the vault namespace.
VAULTED_METADATA_KEY = "secret_vaulted"


#: The free-text columns of a history snapshot besides its body. Every history
#: reader masks them under the same rule as the body.
HISTORY_TEXT_FIELDS = (
    "category",
    "subcategory",
    "source_model",
    "source_provider",
    "source_session",
    "source_agent",
    "snapshot_by",
    "change_type",
)


def mask_history_fields(row: Mapping[str, Any], mask: Callable[[str], str]) -> dict[str, Any]:
    """A copy of ``row`` with its history text columns passed through ``mask``."""
    masked = dict(row)
    for name in HISTORY_TEXT_FIELDS:
        if isinstance(masked.get(name), str) and masked[name]:
            masked[name] = mask(masked[name])
    return masked


def is_vault_designated(row: Any) -> bool:
    """Whether a memory (or memory-shaped record) belongs to the vault.

    The one predicate every import, export and conversion path uses: the vault
    namespace, or the vault marker in the metadata, whichever form (object or
    JSON text) the metadata travels in. A row that carries the ``archive``
    entry of its memory is designated when either copy says so. ``row`` is a
    mapping or a backend row.
    """

    def field(name: str) -> Any:
        if hasattr(row, "keys"):
            try:
                return row[name] if name in row.keys() else None
            except (KeyError, IndexError, TypeError):
                return None
        return getattr(row, name, None)

    if field("namespace") == VAULT_NAMESPACE:
        return True
    for name in ("metadata", "metadata_json"):
        metadata = field(name)
        if isinstance(metadata, (bytes, bytearray)):
            metadata = metadata.decode("utf-8", "replace")
        if isinstance(metadata, str) and (VAULTED_METADATA_KEY in metadata or "\\u" in metadata):
            try:
                metadata = load_stored_json(metadata)
            except ValueError:
                # Unreadable text that names the marker is treated as marked.
                if names_json_marker(metadata, VAULTED_METADATA_KEY):
                    return True
        if hasattr(metadata, "get") and metadata.get(VAULTED_METADATA_KEY):
            return True
    archive = field("archive")
    return isinstance(archive, Mapping) and is_vault_designated(archive.get("memory"))


def leaves_vault(source: Any, target_namespace: Any) -> bool:
    """Whether ``source`` is vault data that a write would place in a live row outside the vault.

    The one rule every path that copies an older or parallel version into the
    live row uses (revert, merge): such a write is refused, because the live
    row is read under its own namespace.
    """
    return target_namespace != VAULT_NAMESPACE and is_vault_designated(source)


def with_vault_designation(metadata: Any, namespace: Any, *sources: Any) -> Any:
    """``metadata`` for a row in ``namespace`` that was made from ``sources``.

    The one rule every path that rewrites, merges or flattens a row uses: when
    any source is designated as vault data and the new row would not say so,
    the vault marker is added. Otherwise ``metadata`` is returned as it is.
    """
    if is_vault_designated({"namespace": namespace, "metadata": metadata}) or not any(
        map(is_vault_designated, sources)
    ):
        return metadata
    if isinstance(metadata, str):
        try:
            metadata = load_stored_json(metadata)
        except ValueError:
            metadata = {"_raw": metadata}
    return {**(metadata if isinstance(metadata, Mapping) else {}), VAULTED_METADATA_KEY: True}


# M6 (code-health decisions 2026-10-31): version stamp for the classifier's
# verdicts. A CLEAN verdict recorded at ingest is only trusted at read time
# while the classifier that produced it is this one — bump this whenever a
# detector is added, relaxed or tightened (any change that could turn a
# previously-CLEAN text into REDACT/VAULT), and every stored marker written by
# an older classifier stops matching, so ``redact_field_with_stored`` resumes
# recomputing for those rows. The marker is SERVER-ONLY (see M1,
# ``persisted_text_classification.strip_caller_secret_metadata``).
# v4: more package-registry, cloud and model-provider token prefixes.
# v2 (MN-07): Stripe ``sk_/rk_/pk_live_|test_`` keys, JWTs, the AWS secret
# access key shape, and whitespace-split tokens are now detected.
SECRET_CLASSIFIER_VERSION = 4

# Metadata key holding the per-field CLEAN verdicts written at ingest
# (``{field_name: classifier_version}``). SERVER-ONLY, like every other
# ``secret_*`` key: stripped from caller input on every write path.
SECRET_CLEAN_MARKER_KEY = "secret_field_classifiers"


class SecretClass(str, Enum):
    CLEAN = "clean"
    REDACT = "redact"  # incidental span — keep memory, mask span on default read
    VAULT = "vault"  # credential carrier — isolate whole memory


# ── High-confidence provider/credential shapes ─────────────────────────
# Each pattern matches an actual secret *value*, not a mention of one.
# These are unambiguous enough to vault the whole memory.

# A private-key block is matched COMPLETE: from the opening fence through
# the matching closing fence (same key kind), covering any line wrapping
# of the encoded body. When the closing fence is missing the span runs to
# the end of the text — the fail-closed direction, so a truncated block
# never leaves body bytes behind. Several blocks in one text each match
# separately. Public blocks (CERTIFICATE, PUBLIC KEY) and prose about key
# headers do not match: the kind must end in PRIVATE KEY.
_PEM_PRIVATE_RE = re.compile(
    r"-----BEGIN (?P<pem_kind>[A-Z ]*PRIVATE KEY)-----[\s\S]*?(?:-----END (?P=pem_kind)-----|\Z)"
)

_HIGH_CONFIDENCE: list[tuple[str, re.Pattern]] = [
    # GitHub tokens: ghp_, gho_, ghu_, ghs_, ghr_ + fine-grained github_pat_
    ("github_pat", re.compile(r"\bgithub_pat_[0-9A-Za-z_]{20,}")),
    ("github_classic", re.compile(r"\bgh[pousr]_[0-9A-Za-z]{30,}")),
    # GitLab personal/project/group access tokens
    ("gitlab_pat", re.compile(r"\bglpat-[0-9A-Za-z_-]{18,}")),
    # OpenAI / Anthropic / OpenRouter style sk- keys (require a long body
    # so the bare word "sk-" or "sk-test" in prose doesn't trip it)
    ("sk_key", re.compile(r"\bsk-(?:proj-|ant-|or-v1-|live-|test-)?[0-9A-Za-z_-]{20,}")),
    # xAI
    ("xai_key", re.compile(r"\bxai-[0-9A-Za-z]{20,}")),
    # Stripe secret/restricted/publishable keys. Stripe writes the key family
    # and mode with an UNDERSCORE (sk_live_, rk_test_, pk_live_, ...), which
    # the hyphen-only sk_key family above can never match (MN-07). The mode
    # word is mandatory here so ordinary prose ("pk_", "sk_") cannot trip it.
    ("stripe_key", re.compile(r"\b[prs]k_(?:live|test)_[0-9A-Za-z]{10,}")),
    # JWTs (JWS/JWE): the header segment is base64url JSON, so it always
    # starts "eyJ". Requiring all three dot-separated segments keeps the bare
    # "eyJ" prefix in prose (a base64url explainer) CLEAN. Slack/other
    # provider tokens that start with "xox" are matched separately.
    (
        "jwt",
        re.compile(r"\beyJ[0-9A-Za-z_-]{8,}\.eyJ[0-9A-Za-z_-]{8,}\.[0-9A-Za-z_-]{8,}"),
    ),
    # AWS access key id
    ("aws_akia", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    # Google API key
    ("google_api", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
    # Slack tokens
    ("slack", re.compile(r"\bxox[baprs]-[0-9A-Za-z-]{10,}")),
    # Package registry, cloud and model-provider tokens
    ("buildkite", re.compile(r"\bbk(?:ua|rt|at)_[0-9A-Za-z]{30,}")),
    ("cloudflare", re.compile(r"\bcf(?:ut|at|k)_[0-9A-Za-z]{30,}")),
    ("nvidia_api", re.compile(r"\bnvapi-[0-9A-Za-z_-]{40,}")),
    ("groq", re.compile(r"\bgsk_[0-9A-Za-z]{40,}")),
    ("docker_pat", re.compile(r"\bdckr_(?:pat|oat)_[0-9A-Za-z_-]{20,}")),
    ("pypi", re.compile(r"\bpypi-AgE[0-9A-Za-z_-]{40,}")),
    ("huggingface", re.compile(r"\bhf_[0-9A-Za-z]{30,}")),
    ("npm", re.compile(r"\bnpm_[0-9A-Za-z]{36}")),
    # PEM private key blocks (complete block — see _PEM_PRIVATE_RE)
    ("pem_private", _PEM_PRIVATE_RE),
]

# ── Split tokens (MN-07) ───────────────────────────────────────────────
# A credential written in the middle of a sentence has no prefix anchor:
#   "the AWS secret access key is wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
# and a long token is often line-wrapped or copied in fragments:
#   "token: abcdefghijklmn" / "opqrstuvwxyz0123456789"   (continuation line)
#   "sk_live_51H8...TyU iOpAsDfGh"                        (wrapped key)
# The generic detectors miss both because neither fragment is anchored or,
# individually, secret-grade. These two patterns cover that family:
#
# * _AWS_SECRET_RE — the AWS secret access key shape (40 chars of mixed
#   base64 alphabet, as issued); VAULT wherever it appears, since that value
#   has no non-credential use. ``_iter_vault_shapes`` below keys off the
#   same pattern, so a status-id exemption can never blank one.
# * _iter_split_token_spans — a run of 2-6 whitespace-separated fragments
#   that together form one base64url/Stripe-shaped token.
_AWS_SECRET_RE = re.compile(r"(?<![0-9A-Za-z/+=])[0-9A-Za-z/+=]{40}(?![0-9A-Za-z/+=])")
_HEX_ONLY_RE = re.compile(r"[0-9a-fA-F]+")


def _aws_secret_shaped(candidate: str) -> bool:
    """True when a 40-char base64-alphabet run can plausibly be an AWS secret key.

    The pattern alone matches every 40-hex git SHA, every long identifier
    and many paths. An issued key is random over 64 symbols, so it is not
    all hex, it carries both an upper- and a lower-case letter, it is not
    a CamelCase identifier, and it is not a path: a random key holds three
    or more slashes about 2% of the time, a path nearly always does, and a
    leading ``/`` or ``~`` is a path whatever follows.
    """
    if _HEX_ONLY_RE.fullmatch(candidate):
        return False
    if not re.search(r"[A-Z]", candidate) or not re.search(r"[a-z]", candidate):
        return False
    if candidate.count("/") >= 3 or candidate[:1] in "/~":
        return False
    segments = [seg for seg in candidate.split("/") if seg]
    if candidate.count("/") >= 2 and segments and all(_path_segment_is_words(seg) for seg in segments):
        return False
    if _SPLIT_IDENT_RE.fullmatch(candidate):
        return False
    return True


def _path_segment_is_words(segment: str) -> bool:
    return all(_segment_is_word(part) for part in re.split(r"[._-]", segment) if part)


def _segment_is_word(part: str) -> bool:
    """A number, a (Camel)Case word, a 1-2 letter stub or a short capital code."""
    return bool(
        re.fullmatch(r"[0-9]+", part)
        or _SPLIT_IDENT_RE.fullmatch(part)
        or re.fullmatch(r"[a-z]{1,2}", part)
        or re.fullmatch(r"[A-Z][0-9A-Z]{0,3}", part)
    )


# The AWS access-key id (aws_akia, above) is what the IAM console shows
# next to this secret, so "AKIA... <secret>" vaults and masks both halves.

# A token split across a line break or a space: two to six fragments, each
# >= 6 [0-9A-Za-z_-] chars, joined by one space, two horizontal space/tab
# chars, or a single newline. At least one fragment must be SECRET-SHAPED
# (token-grade entropy or a digit) — word-wrapped prose is all lowercase
# words, so it never joins ("the history shows every recovery run was
# healthy"). The whole joined run must then reach 20 chars, carry both a
# digit and a letter, and be mostly token-grade characters once the low-
# entropy filler (digits, dictionary-style words, hex runs) is discounted;
# that mix is what a wrapped credential has and a sentence does not. A
# hard-wrapped JWT that breaks at a dash or a dot is NOT reassembled; both
# halves are then still caught by their own anchored families in the common
# case (the eyJ header half by the jwt family), and this is deliberately not
# widened to "." so that prose sentences and dotted versions cannot be
# swallowed. Like the hex-blob detector, a run whose immediate context is a
# sha/commit/digest reference is prose, not a credential, and is exempt.

_SPLIT_PIECE_RE = re.compile(r"(?<![0-9A-Za-z_-])[0-9A-Za-z_-]{6,}(?![0-9A-Za-z_-])")
_SPLIT_GAP_RE = re.compile(r"[ \t]{1,2}|[ \t]*\r?\n[ \t]{0,2}")
# A wrapped credential is reassembled as every consequent chain of pieces
# from each start, not just the longest one: the JWT family is three pieces
# and the Stripe family two, but the sentence before them is not part of
# either ("jwt eyJ... eyJ... SflK..." — the safe answer is two spans that
# leave the word "jwt" alone, not one span that swallows it).
_SPLIT_MAX_PIECES = 6
_SPLIT_MIN_TOTAL = 20
# Characters a base64url/Stripe token body is drawn from. A run whose every
# character belongs here is a credential; a sentence brings in punctuation,
# or digits in an ordinary place, that a token never would.
_SPLIT_TOKEN_CHARS_RE = re.compile(r"[A-Za-z0-9_\-./+=]+")
_SPLIT_LOW_ENTROPY_RE = re.compile(r"[0-9]{4,}|[0-9a-fA-F]{8,}")
_SPLIT_MIN_TOKEN_RATIO = 0.6
# Lowercase word + trailing digits ("build2026") is prose; mixed case is a
# token tail and is left alone.
_SPLIT_FRAGMENT_TRAILING_DIGITS_RE = re.compile(r"\A[a-z]{3,}[0-9]{1,9}\Z")
# A bare YYYYMMDD date is a date, not a token fragment ("payment endpoint
# 20261017"); a JWT fragment with the same digits also carries mixed case.
_SPLIT_DATE_FRAGMENT_RE = re.compile(r"\A(?:19|20)[0-9]{6}\Z")
# Numbers and lowercase words joined by hyphens: a UUID chunk, a version, a
# kebab-case phrase. A credential fragment joins with "_" or not at all.
_SPLIT_HYPHENATED_PROSE_RE = re.compile(r"\A(?:[0-9]+|[a-z]+)(?:-(?:[0-9]+|[a-z]+))+\Z")
_SPLIT_UUID_FRAGMENT_RE = re.compile(r"\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z")
_SPLIT_HEX_FRAGMENT_RE = re.compile(r"\A[0-9a-fA-F]{7,64}\Z")
_SPLIT_WORD_FRAGMENT_RE = re.compile(r"\A[A-Z]?[a-z]{5,}\Z")


def _iter_split_token_spans_unanchored(text: str):
    """Yield (start, end) spans of tokens split across whitespace.

    Adjacent fragments (separated only by a space or a single newline) are
    joined and every consequent chain of them is tested: a chain qualifies
    when it reaches 20 chars, carries both a digit and a letter, is made
    only of token-alphabet characters, and is not mostly date/hex filler.
    Each returned span covers the whole chain including the gaps, so
    redaction leaves no fragment behind.
    """
    pieces = list(_SPLIT_PIECE_RE.finditer(text))
    for first in range(len(pieces)):
        end = pieces[first].end()
        run = [pieces[first].group(0)]
        for nxt in range(first + 1, min(len(pieces), first + _SPLIT_MAX_PIECES)):
            gap = text[end : pieces[nxt].start()]
            if not _SPLIT_GAP_RE.fullmatch(gap):
                break
            end = pieces[nxt].end()
            run.append(pieces[nxt].group(0))
            if _split_chain_is_token(run, text, pieces, first):
                yield pieces[first].start(), end


# A wrapped credential is only reported when it is ANCHORED: it starts with a
# known credential prefix, or a credential keyword sits just before it
# ("API key: <part>\n<part>"). Unanchored, prose and identifiers produced
# ~3,000 false redactions on the production corpus. A chain that ends in a
# plain word ("... Models") stops before that word.
_SPLIT_ANCHOR_PREFIX_RE = re.compile(
    r"(?:[prs]k_(?:live|test)_|eyJ|gh[pousr]_|github_pat_|glpat-|xox[abprs]-|AKIA|ASIA|AIza|sk-|bk(?:ua|rt|at)_|cf(?:ut|at|k)_|nvapi-|gsk_|dckr_(?:pat|oat)_|pypi-|hf_|npm_)"
)
_SPLIT_ANCHOR_WORD_RE = re.compile(
    r"(?i)\b(?:token|secret|password|passwd|api[_ -]?key|access[_ -]?key|bearer|credential|private[_ -]?key|"
    r"client[_ -]?secret)s?\b[^\n]{0,12}\Z"
)
_SPLIT_LAST_PIECE_RE = re.compile(r"[0-9A-Za-z_-]+\Z")


def _iter_split_token_spans(text: str):
    """Yield (start, end) spans of anchored credentials split across whitespace."""
    for start, end in _iter_split_token_spans_unanchored(text):
        if not (
            _SPLIT_ANCHOR_PREFIX_RE.match(text, start) or _SPLIT_ANCHOR_WORD_RE.search(text[max(0, start - 40) : start])
        ):
            continue
        last = _SPLIT_LAST_PIECE_RE.search(text[start:end])
        if last and _SPLIT_WORD_FRAGMENT_RE.match(last.group(0)):
            continue
        yield start, end


def _fragment_is_token_grade_base(frag: str) -> bool:
    """True if one fragment alone is credential-shaped rather than a word."""
    if _SPLIT_DATE_FRAGMENT_RE.match(frag) or _SPLIT_HYPHENATED_PROSE_RE.match(frag):
        return False
    # A canonical UUID, a bare hex digest and an ordinary word (lower-case
    # or Capitalised, "Category") are identifiers and prose, never the tail
    # of a wrapped credential; without this "job <uuid>\nCategory ..." joined
    # an id across the newline into the sentence that follows it.
    if _SPLIT_UUID_FRAGMENT_RE.match(frag) or _SPLIT_HEX_FRAGMENT_RE.match(frag) or _SPLIT_WORD_FRAGMENT_RE.match(frag):
        return False
    # A lowercase word with a short trailing number ("build2026") is prose;
    # the same shape with a case shift is a token tail ("SflKxwRJSMeKK").
    if _SPLIT_FRAGMENT_TRAILING_DIGITS_RE.match(frag):
        return False
    if re.search(r"[A-Z]", frag) or re.search(r"[^0-9A-Za-z]", frag):
        return True
    # All-lowercase: token-grade only if the digits are a long run a word
    # plus a year does not produce ("opqrstuvwxyz0123456789", not
    # "endpoint20261017").
    digits = re.search(r"[0-9]+\Z", frag)
    return bool(digits) and len(digits.group(0)) >= 10


_SPLIT_ALLCAPS_RE = re.compile(r"\A[A-Z]{2,}[0-9]{0,4}\Z")
# cixDrmPlatform2, HTTPServer, MyLongIdentifier: words run together, not a token.
# Same language as the nested-quantifier form "(?:[A-Z]?[a-z]{3,}|[A-Z]{2,})+[0-9]{0,4}": every
# lower-case run is 3 or more letters, a capital run may lead a lower-case run, and a capital run
# at the end needs 2 or more. The nested form backtracked exponentially on a long letter run that
# ends in a character outside the pattern (a 40-letter word before "_" took about half a second).
_SPLIT_IDENT_RE = re.compile(r"\A(?=[A-Za-z])(?:[A-Z]*[a-z]{3,}+)*(?:[A-Z]{2,})?[0-9]{0,4}\Z")
# test_foo_bar_1, R1A-BB, rk3588-v2: segments that are each a word or a number.
_SPLIT_SEGMENTED_RE = re.compile(r"\A[A-Za-z0-9]+(?:[_-][A-Za-z0-9]+)+\Z")


def _fragment_is_token_grade(frag: str) -> bool:
    """True if one fragment alone is credential-shaped rather than prose or an identifier.

    Measured on the production corpus: snake_case test names, ALLCAPS words,
    CamelCase identifiers, kebab/snake segments that are all words, and
    fragments under 8 chars without all of upper, lower and a digit are
    ordinary text, never the tail of a wrapped credential.
    """
    if not _fragment_is_token_grade_base(frag):
        return False
    if _SPLIT_ALLCAPS_RE.match(frag) or _SPLIT_IDENT_RE.match(frag):
        return False
    if _SPLIT_SEGMENTED_RE.match(frag) and all(_segment_is_word(part) for part in re.split(r"[_-]", frag)):
        return False
    if len(frag) < 8 and not (re.search(r"[A-Z]", frag) and re.search(r"[a-z]", frag) and re.search(r"[0-9]", frag)):
        return False
    return True


def _split_chain_is_token(run: list[str], text: str, pieces, first: int) -> bool:
    """True when this chain of whitespace-separated fragments is one token."""
    if len(run) < 2:
        return False
    if not any(_fragment_is_token_grade(frag) for frag in run):
        return False
    joined = "".join(run)
    if len(joined) < _SPLIT_MIN_TOTAL:
        return False
    if not re.search(r"[0-9]", joined) or not re.search(r"[A-Za-z]", joined):
        return False
    if not _SPLIT_TOKEN_CHARS_RE.fullmatch(joined):
        return False
    if len(_SPLIT_LOW_ENTROPY_RE.sub("", joined)) < _SPLIT_MIN_TOKEN_RATIO * len(joined):
        return False
    # A sha/commit/digest reference is prose, exactly as for the hex-blob
    # detector, and so is a run that merely continues one.
    if _SHA_CONTEXT_RE.search(text[max(0, pieces[first].start() - 30) : pieces[first].start()]):
        return False
    return True


# ── Generic assignment: key/secret/password/token/bearer = <value> ─────
# Conservative: the *value* must itself be secret-grade (>=12 chars, mixed,
# not an obvious placeholder) for VAULT; otherwise REDACT the span.
_ASSIGN_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|pass|secret|credential|login|api[_-]?key|access[_-]?token|auth[_-]?token|bearer|token)\b"
    # Horizontal whitespace only around the separator so a value on the NEXT
    # line is not vacuumed into the assignment (ngc-review 2026-06-13).
    r"[ \t]*[:=][ \t]*"
    r"(['\"]?)([^\s'\"]{4,})\2"
)

# ── Credential PROSE patterns (release-blocking 2026-06-13) ────────────
# Token-SHAPE regexes above miss credentials written as natural prose:
#   "sudo password X", "root pw X", "ssh mini@host sudo password = 'mini'".
# These match the VALUE so the span can be redacted, and (when the
# surrounding memory reads as a credential record) drive VAULT.
#
# NO-COLON prose assignment: "<secret-word> <value>" with an optional
# linking verb/symbol. Catches "sudo password X", "root pw X",
# "login password X", "the password is X". The value is captured so it
# can be masked. Kept conservative: requires a recognised secret word as
# the head and a non-placeholder token of length >=3 as the value.
_PROSE_PASS_RE = re.compile(
    r"(?ix)"
    r"\b(?:sudo[ \t]+|root[ \t]+|admin[ \t]+|user[ \t]+|login[ \t]+|ssh[ \t]+)?"
    r"(password|passwd|pwd|pass|passphrase|secret|credential)\b"
    # Linker is CONSUMED when present so the verb ("is"/"was"/"set to")
    # is never mistaken for the value (ngc-review 2026-06-13). HORIZONTAL
    # whitespace only ([ \t], not \s) so the value is never pulled off the
    # NEXT line (ngc-review 2026-06-13 round 12).
    r"(?:[ \t]+(?:is|was|set[ \t]to|equals?)[ \t]+|[ \t]*(?:=|:|->|→)[ \t]*|[ \t]+)"
    # Value: either a QUOTED span (may contain spaces — "correct horse")
    # or an UNQUOTED single token. Two alternatives so a quoted multi-word
    # passphrase is captured whole, not just the first word (ngc-review
    # 2026-06-13). Group 2 = quote char; group 3 = quoted-inner; group 4 = bare.
    r"(?:(['\"`])([^'\"`]{3,})\2|([^\s'\"`,;]{3,}))"
)

# sshpass exposes the password inline: `sshpass -p 'X'` / `sshpass -pX`.
_SSHPASS_RE = re.compile(r"(?i)\bsshpass\s+-p\s*(['\"]?)([^\s'\"]{1,})\1")

# `ssh user@host ... password ... <value>` — the trailing value.
# Covered by _PROSE_PASS_RE; this catches `pw=` style inside connect notes.
# Horizontal whitespace only so a value on the next line is not vacuumed
# (ngc-review 2026-06-13).
_PW_KV_RE = re.compile(r"(?i)\b(?:root[ \t]+pw|pw|sudo[ \t]+pw)\b[ \t]*[:=]?[ \t]*(['\"]?)([^\s'\"]{3,})\1")

# Credential-record shorthand: "<user>/<password>" or "<user>:<password>".
# This is intentionally narrower than a generic path/key-value parser:
#   * the left side must start at a non-path/non-URL boundary
#   * the password segment cannot contain path/URL separators
#   * the password is validated by _record_password_is_credential()
#   * git refs / branch names ("live/server-snapshot-20261017") are rejected
#     by _record_password_is_credential(), which checks the LEFT half for a
#     common ref prefix and the right half for a slug shape (a branch name
#     is not a credential record).
_CRED_RECORD_TOKEN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9._%+/:@-])"
    r"([A-Za-z][A-Za-z0-9._-]{0,31})"
    r"([/:])"
    r"([^\s'\"`,;/:<>()\[\]{}]{6,})"
    r"(?![A-Za-z0-9._%+/:@-])"
)

# PasswordAuthentication directive (sshd_config). Whole token is sensitive
# as a security-posture disclosure; mask the keyword+value.
_PWAUTH_RE = re.compile(r"(?i)\bPasswordAuthentication\s+(?:yes|no|[^\s]+)")

# URI connection strings carrying inline credentials:
#   postgres://user:pass@host, redis://:pass@host, mongodb+srv://u:p@h, etc.
# Match the WHOLE URI through host + path + query (up to whitespace) so the
# masked span leaves no trailing db-name/query fragment (ngc-review
# 2026-06-13). The credential is the user:pass@ section; we redact the full
# URI because a half-masked connection string is both leaky and malformed.
# Terminator excludes whitespace AND common closing/trailing punctuation so
# the mask doesn't eat a Markdown ``)``/``]`` or a sentence-final ``.``/``,``
# that follows the URL in prose. REQUIRES at least the host char after ``@``
# (``+`` not ``*``) so the host/path is never left unmasked (ngc-review
# 2026-06-13).
_URI_TAIL = r"[^\s'\")\]}>,;]+"
_CONN_URI_RE = re.compile(
    r"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|redis|rediss|mongodb(?:\+srv)?|amqps?|ldaps?|"
    r"sftp|ftp|smb)://[^:@/\s]+:[^@/\s]+@" + _URI_TAIL
)
# Generic HTTP(S) basic-auth in URL: https://user:pass@host/path?query
_BASIC_AUTH_URI_RE = re.compile(r"(?i)\bhttps?://[^:@/\s]+:[^@/\s]+@" + _URI_TAIL)

# .env-style ALLCAPS assignment near a secret-ish name with a long value:
#   DB_PASSWORD=abcd1234efgh, API_TOKEN=...., REDIS_AUTH=....
_ENV_SECRET_RE = re.compile(
    r"(?i)\b([A-Z0-9_]*"
    r"(?:PASS|PASSWORD|PWD|SECRET|TOKEN|APIKEY|API_KEY|KEY|AUTH|CREDENTIAL)"
    # Horizontal whitespace only around "=" so a value on the next line is
    # not vacuumed (ngc-review 2026-06-13).
    r"[A-Z0-9_]*)[ \t]*=[ \t]*(['\"]?)([^\s'\"]{8,})\2"
)


# Explicit secret denylist — specific credentials that must ALWAYS be masked
# and drive VAULT wherever they appear, even when every other heuristic misses
# the surrounding prose shape. The generic heuristics catch these in credential
# context ("password=X", "sshpass -p X"); the denylist is what still catches a
# bare, low-entropy value dropped into ordinary prose.
#
# STORED AS DIGESTS, NEVER PLAINTEXT. A denylist of real credentials is itself
# a credential leak: this module ships in a published sdist, so any literal
# here would be permanently readable by anyone who downloads the package. Only
# SHA-256 digests are held, and candidate tokens are hashed for comparison, so
# the list can name a secret without disclosing it.
#
# Deployments add their own via MNEMOS_SECRET_DENY_LITERALS (comma-separated,
# plaintext in the environment, hashed at import and never retained).
def _deny_literals_from_env() -> str:
    """Operator-supplied extra denylist literals.

    Read through ``core.config`` so every process-environment reference stays
    in that module, which the env-discipline lint enforces.
    """
    from mnemos.core.config import runtime_env_value

    return runtime_env_value("MNEMOS_SECRET_DENY_LITERALS", "")


_DENY_DIGESTS: frozenset[str] = frozenset(
    {
        # Fleet credentials confirmed to have leaked into prose.
        "bf746deac1e9a391abe084a369b304c783de51c2173e60131e8d842e8cb6eb88",
        "f920dc9b6fcc7d037f1300269976db036549da3af4117f91a14709c42a097885",
        # Obviously-fake value used by the module self-test and unit tests, so
        # the denylist path is exercised without shipping a real credential.
        "dbba25a7a6cbcac63a326941b395a9d3ddcdd0d8beb5f316ca78cb6f9b23a870",
        "5eb17397dbb83e35b60e3f79efd4f96be85e965bc35ff6205bb731ad88b6a000",
    }
    | {hashlib.sha256(lit.strip().encode()).hexdigest() for lit in _deny_literals_from_env().split(",") if lit.strip()}
)

# Candidate tokens: a denylisted value appears as a whitespace/quote-delimited
# run, so tokenising is enough and avoids hashing every window of the text.
_TOKEN_RE = re.compile(r"[^\s,;:'\"()\[\]{}<>]+")


def _is_denylisted(value: str) -> bool:
    """True if ``value`` hashes to a denylisted credential."""
    if not value:
        return False
    return hashlib.sha256(value.encode()).hexdigest() in _DENY_DIGESTS


def _iter_denylisted(text: str):
    """Yield (start, end) spans of denylisted tokens found in ``text``."""
    for mo in _TOKEN_RE.finditer(text):
        tok = mo.group(0)
        if _is_denylisted(tok):
            yield mo.start(), mo.end()
            continue
        # Trailing punctuation ("...<secret>." / "'X'") is common in prose.
        stripped = tok.strip(".!?'\"`")
        if stripped and stripped != tok and _is_denylisted(stripped):
            off = tok.find(stripped)
            yield mo.start() + off, mo.start() + off + len(stripped)


# Headers/markers that declare a memory to be a CREDENTIAL RECORD (the
# whole thing exists to store secrets) -> VAULT the entire memory.
_CRED_RECORD_RE = re.compile(
    r"(?i)(infrastructure\s+credentials|🔑\s*credential|credential\s*:|"
    r"ssh\s+access\s+patterns|access\s+credentials|fleet\s+passwords?|"
    r"login\s+credentials|root\s+login\s+password)"
)

# Long hex blob (40+). VERY false-positive-prone (git SHA = 40 hex).
# Only treat a hex blob as a secret-span (REDACT, never auto-VAULT) when
# it is 64+ chars (SHA-256-token grade) AND not preceded by SHA/commit
# context. 40-char SHAs in prose are left CLEAN by design.
_HEX_BLOB_RE = re.compile(r"\b[0-9a-fA-F]{64,}\b")
# FB112 (2026-11-02): underscore-aware, so the sha keyword inside a JSON-ish
# status field name ("head_sha", "last_good_head_sha") — where `_` and `s` are
# both word chars and `\b` alone can never fire — still counts as sha/commit
# context for the 30-char window before a long hex blob.
_SHA_CONTEXT_RE = re.compile(r"(?i)(?:\b|_)(sha|commit|sha256|sha-256|digest|hash|md5)(?:\b|_)")

_PLACEHOLDER_RE = re.compile(
    r"(?i)\A(x{3,}|\*{3,}|<[^>]+>|your[_-]?\w+|changeme|placeholder|redacted|"
    r"example|todo|none|null|n/?a|\.\.\.|\$\{?\w+\}?|__\w+__)\Z"
)

# Words that legitimately follow a secret-noun in ordinary prose and must
# NOT be treated as the secret value: "password rotation", "password is
# required", "password auth enabled", "credential management", etc.
# FB112 (2026-11-02): numeric pass/coverage tallies and percentages are not
# password values ("tests pass 412/412", "97.3%", "4895|2").
_TALLY_VALUE_RE = re.compile(r"^(?:\d+[/.,|])+\d+%?$|^\d+%$")

_PROSE_STOPWORDS: frozenset[str] = frozenset(
    {
        "is",
        "was",
        "are",
        "the",
        "a",
        "an",
        "to",
        "for",
        "of",
        "and",
        "or",
        "set",
        "reset",
        "rotation",
        "rotate",
        "rotated",
        "required",
        "enabled",
        "disabled",
        "auth",
        "authentication",
        "management",
        "manager",
        "policy",
        "store",
        "vault",
        "field",
        "value",
        "prompt",
        "needed",
        "missing",
        "empty",
        "blank",
        "default",
        "strength",
        "complexity",
        "expiry",
        "expires",
        "expired",
        "hash",
        "hashed",
        "salted",
        "must",
        "should",
        "will",
        "here",
        "above",
        "below",
        "via",
        "with",
        "without",
        "per",
        "this",
        "that",
        "credentials",
        "credential",
        "secrets",
        "secret",
        "manager.",
        "less",
        "based",
        "protected",
        "stored",
    }
)


def _value_is_secret_grade(value: str) -> bool:
    """True if an assignment RHS looks like a real secret, not a label."""
    if _PLACEHOLDER_RE.match(value):
        return False
    if len(value) < 12:
        return False
    # require some entropy: at least two of {lower, upper, digit, symbol}
    classes = sum(bool(re.search(p, value)) for p in (r"[a-z]", r"[A-Z]", r"[0-9]", r"[^0-9A-Za-z]"))
    return classes >= 2


# Common NON-secret RHS values that frequently follow a secret-ish word in
# config/prose ("pass = true", "login: user", "token: enabled"). A weak
# assignment with one of these values is NOT redacted.
_NONSECRET_ASSIGN_VALUES: frozenset[str] = frozenset(
    {
        "true",
        "false",
        "yes",
        "no",
        "on",
        "off",
        "enabled",
        "disabled",
        "none",
        "null",
        "nil",
        "user",
        "users",
        "admin",
        "root",
        "guest",
        "required",
        "optional",
        "default",
        "auto",
        "manual",
        "ok",
        "set",
        "unset",
        "empty",
        "blank",
        "valid",
        "invalid",
        "active",
        "inactive",
        "public",
        "private",
        "value",
        "string",
        "int",
        "bool",
        "type",
    }
)
# High-signal assignment heads: a value here is password-grade by intent
# even if weak, so a short/quoted value should still be masked.
_STRONG_ASSIGN_HEADS = re.compile(r"(?i)\A(password|passwd|pwd|pass|passphrase|secret)\Z")


def _weak_assign_worth_redacting(head: str, value: str) -> bool:
    """Whether a NON-secret-grade assignment value should still be redacted.

    An explicit ``<credential-head> = <value>`` assignment (the head is one
    of password/token/api_key/secret/bearer/login/credential/...) is a
    deliberate credential record, so its value is masked UNLESS the value is
    a recognised config token ("true"/"user"/"enabled"/...), a placeholder,
    or a stopword — those are config/prose, not secrets (ngc-review
    2026-06-13). This keeps `pass=true` / `login:user` / `token:enabled`
    CLEAN while masking `token=abc123` / `login: s3cr3t` / `api_key=abcd`.
    """
    v = value.strip()
    if v.lower() in _NONSECRET_ASSIGN_VALUES or v.lower() in _PROSE_STOPWORDS:
        return False
    if _PLACEHOLDER_RE.match(v):
        return False
    # Any remaining non-config, non-placeholder value after an explicit
    # credential head is masked. (High-signal password heads are a subset;
    # _STRONG_ASSIGN_HEADS kept for callers/tests that want the distinction.)
    return True


def _prose_value_is_credential(value: str) -> bool:
    """Heuristic for a NO-colon prose value like 'sudo password <value>'.

    Reject obvious English stopwords/labels so 'password rotation' or
    'password is required' don't redact. Accept anything that looks like a
    real token: a known fleet literal, a mixed-class token, or a short
    quoted-style secret.
    """
    v = value.strip()
    if not v or _PLACEHOLDER_RE.match(v):
        return False
    if v.lower() in _PROSE_STOPWORDS:
        return False
    if _is_denylisted(v):
        return True
    # A plausible password: >=4 chars and not a plain dictionary word.
    if len(v) < 4:
        return False
    has_symbol = bool(re.search(r"[^0-9A-Za-z]", v))
    has_digit = bool(re.search(r"[0-9]", v))
    has_mixed_case = bool(re.search(r"[a-z]", v)) and bool(re.search(r"[A-Z]", v))
    if has_symbol or has_digit or has_mixed_case:
        return True
    # An all-lowercase plain-alpha bare token after a password noun (e.g.
    # "password prompt", "password fido") is too ambiguous to redact on its
    # own — most are ordinary English (ngc-review 2026-06-13 FP fix). It is
    # still caught when QUOTED (the quoted branch in classify() flags it) or
    # when the memory is a CREDENTIAL RECORD (the record escalation VAULTs
    # the whole memory). A bare all-lowercase word is NOT a credential here.
    return False


# Common git ref / branch-namespace prefixes. These appear on the LEFT side of
# the "/" in a branch name ("live/server-snapshot-20261017") — i.e. in the
# record's *user* half, not its password half (review finding:
# checking the prefix inside the slug alone never matched, so prefixed
# branches still tripped the record detector).
_GIT_REF_PREFIX_RE = re.compile(
    r"(?i)(?:fix|feat|chore|docs|live|wip|review|release|hotfix|deploy|"
    r"canonical|audit|refs|origin)"
)

# Branch/ref slugs are lowercase [a-z0-9._-] segments separated by "-". Real
# passwords in the user/password shorthand essentially never look like this
# (they carry upper case or symbols), and a slug always carries a structural
# digit or path-ish segment, so short segments ("a", "b", "v1") are fine:
# "fix/a-b-c" is a branch, not a credential.
_REF_SLUG_TOKEN_RE = re.compile(r"[a-z0-9._-]+")
_REF_SLUG_SEGMENT_RE = re.compile(r"[a-z0-9._]+")

# Structural markers that real branch names / handoff slugs carry and real
# passphrase-style passwords do not: a full date or issue id segment
# ("20261017"; "409" alone is not enough) or a version segment
# ("v1.2.3", "7.0.5"). Passphrases such as "correct-horse-battery-staple"
# or "blue-river-lamp" are pure dictionary words and never match either
# (review: the unprefixed shape alone let those through CLEAN).
_REF_STRUCTURAL_SEGMENT_RE = re.compile(r"(?:\d{4,}|v?\d+(?:\.\d+)+)", re.IGNORECASE)
# Stricter marker for unprefixed records: a date or long issue id
# ("20261017", "12345") or a version ("v1.2.3"), never a bare year.
_REF_STRONG_MARKER_RE = re.compile(r"(?:\d{5,}|v?\d+(?:\.\d+)+)", re.IGNORECASE)
_REF_VERSION_SEGMENT_RE = re.compile(r"v\d+(?:\.\d+)*|\d+(?:\.\d+)+", re.IGNORECASE)

# A diceware/passphrase credential: >=3 hyphen-joined lowercase alpha words
# ("correct-horse-battery-staple", "blue-river-lamp"). Real passphrases are
# deliberately word-shaped, which is exactly what a marker-free unprefixed
# slug looks like -- so this shape stays flagged unless the slug proves
# itself a branch via _REF_STRUCTURAL_SEGMENT_RE (review: shape 2
# must not exempt it). Single-word / short two-word slugs ("docs/api",
# "snapshot") are NOT passphrase-shaped and stay exempt.
_PASSPHRASE_SLUG_RE = re.compile(r"[a-z]{2,}(?:-[a-z]{2,}){2,}")

# Prefixed refs may carry such a slug too ("fix/a-b-c") -- there the prefix
# on the LEFT half is the structural signal, so shape 1 keeps its latitude.


def _record_password_is_git_ref(user: str | None, value: str) -> bool:
    """True when a user/password record is really a git ref / branch name.

    False positive: progress notes whose prose carried git branch names such
    as ``live/server-snapshot-20261017`` or
    ``feat/phase6-model-router-registry-20261016-clean`` were parsed as
    ``live`` / ``server-snapshot-20261017`` credential records. With
    ``multi_span`` two such names VAULTED the whole (plain prose) memory.

    The record qualifies as a branch name only when ``user`` (the half left
    of the separator) and ``value`` (the half right of it) together look like
    a ref, and every character of both is ``[a-z0-9._-]`` — so any upper case
    or symbol (every real password in this family) excludes it.

    Two shapes count:

    * the LEFT half is a common git ref prefix (``fix/...``, ``live/...``,
      ``origin/...``) and the right half is a slug — the branch-name case;
    * the right half is itself hyphenated with at least two segments AND
      carries a structural marker (a >=4-digit all-digit segment such as a
      date ``20261017``, or a version segment ``v1.2.3``/``7.0.5``) — covers
      unprefixed branch names quoted in notes (``alice/server-snapshot-20261017``)
      while leaving diceware/passphrase credentials
      (``alice/correct-horse-battery-staple``, ``admin:blue-river-lamp``)
      flagged: those are dictionary words with no structural segment
      (review — the marker-free shape 2 was a security regression).
    """
    if not value or not _REF_SLUG_TOKEN_RE.fullmatch(value):
        return False
    segments = [s for s in value.split("-") if s]
    if not segments or not all(_REF_SLUG_SEGMENT_RE.fullmatch(s) for s in segments):
        return False
    # A segment mixing letters and digits ("hunter2", "x9q", "phase6") is
    # only branch-like next to a structural marker; without one it is the
    # shape of a password and must stay detectable. Version segments
    # ("v2", "v1.2.3") are branch-shaped and do not count as mixed.
    mixed = any(
        re.search(r"[a-z]", s) and re.search(r"\d", s) and not _REF_VERSION_SEGMENT_RE.fullmatch(s) for s in segments
    )
    left = (user or "").strip()
    if left and _REF_SLUG_TOKEN_RE.fullmatch(left) and _GIT_REF_PREFIX_RE.fullmatch(left):
        if not mixed:
            return True
        return any(_REF_STRUCTURAL_SEGMENT_RE.fullmatch(s) for s in segments)
    # Unprefixed: needs at least two segments, a long numeric id (>= 5
    # digits, e.g. a date or issue number) or a version, and no letter+digit
    # segment. A 4-digit year in a password ("hunter2-2024-secret") is not
    # enough.
    if len(segments) < 2 or mixed:
        return False
    return any(_REF_STRONG_MARKER_RE.fullmatch(s) for s in segments)


def _record_password_is_credential(value: str, user: str | None = None) -> bool:
    """True for password-looking RHS in a bare user/password record token.

    This must be stricter than prose/assignment values because the token
    shape also resembles ordinary relative paths (``src/AliceBeta``) and git
    branch names (``live/server-snapshot-20261017``). ``user`` is the record's
    left half; it is consulted only to recognise a git ref prefix.
    """
    v = value.strip()
    if not v or len(v) < 6 or _PLACEHOLDER_RE.match(v):
        return False
    if _is_denylisted(v):
        return True
    # Git refs / branch slugs ("fix/api-unknown-agent-409-20261016") are
    # handoff prose, not credentials (false-positive fix).
    if _record_password_is_git_ref(user, v):
        return False
    # Dates and version-ish path segments are common in notes and paths.
    if re.fullmatch(r"\d{1,4}[-/]\d{1,2}[-/]\d{1,4}", v):
        return False
    if re.fullmatch(r"v?\d+(?:\.\d+){1,}(?:[-+][0-9A-Za-z.]+)?", v, re.IGNORECASE):
        return False
    # Do not treat email/host-looking tokens as passwords.
    if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", v):
        return False
    if re.fullmatch(r"[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+", v):
        return False
    has_lower = bool(re.search(r"[a-z]", v))
    has_upper = bool(re.search(r"[A-Z]", v))
    has_digit = bool(re.search(r"[0-9]", v))
    has_symbol = bool(re.search(r"[^0-9A-Za-z]", v))
    has_alpha = has_lower or has_upper
    if not has_alpha:
        return False
    # Pure-alpha path/name/release segments are not password-grade, even when
    # mixed case (e.g. AliceBeta, JulyRelease).
    if not (has_digit or has_symbol):
        return False
    # Ordinary password complexity for this shorthand requires both a digit
    # and a symbol. This catches values like Tr0ub4dor&3 without accepting
    # relative path segments that are merely mixed-case words.
    if has_digit and has_symbol:
        return True
    # Fallback for clearly random-looking non-dictionary values that may omit
    # either digits or symbols. Keep it narrow so release labels and names with
    # numbers do not become credential spans.
    classes = sum((has_lower, has_upper, has_digit, has_symbol))
    longest_alpha_run = max((len(m.group(0)) for m in re.finditer(r"[A-Za-z]+", v)), default=0)
    if len(v) >= 12 and classes >= 3 and longest_alpha_run <= 4:
        return True
    # Dictionary-word passphrases carry no digit or symbol, so the ladder
    # above clears them -- but "user/<three+ hyphenated words>" is exactly
    # how a diceware credential is recorded (review regression).
    # The git-ref exemption has already run, so branch names are unaffected.
    return bool(_PASSPHRASE_SLUG_RE.fullmatch(v))


@dataclass
class SecretFinding:
    cls: SecretClass = SecretClass.CLEAN
    reasons: List[str] = field(default_factory=list)
    spans: List[Tuple[int, int]] = field(default_factory=list)  # (start,end) to redact


def _escalate(finding: SecretFinding, cls: SecretClass) -> None:
    """Raise the finding class monotonically (CLEAN < REDACT < VAULT)."""
    order = {SecretClass.CLEAN: 0, SecretClass.REDACT: 1, SecretClass.VAULT: 2}
    if order[cls] > order[finding.cls]:
        finding.cls = cls


# Cheap single-pass prefilter (ngc-review 2026-06-13 perf finding):
# redact-at-retrieval runs classify() on content/compressed/verbatim for
# every returned row. The overwhelming majority of memories contain NO
# secret-ish marker; this one compiled regex (a single C-level scan)
# short-circuits them before the full multi-pattern battery runs. It must
# be a SUPERSET of every signal classify() looks for, so a CLEAN verdict
# from the prefilter is safe — enforced by verify_prefilter_superset() +
# PREFILTER_SAMPLES (the contract test). Triggers: every secret NOUN/head
# the assignment + prose detectors key off (password/pwd/pw/secret/token/
# auth/key/...), so every assignment family is reached through its head
# word (the bare "=" / ":" separators are deliberately NOT triggers — they
# are far too common and the head word always co-occurs); plus "@"
# (URIs/basic-auth), "://" (conn strings), "sshpass", a PEM header, and the
# provider token prefixes + explicit fleet literals. A long hex blob has no
# keyword anchor and is checked separately in _prefilter_hits.
_PREFILTER_RE = re.compile(
    r"(?ix)("
    # secret NOUNS / assignment heads, anchored at a word boundary OR an
    # underscore so ordinary English ("monkey", "passage", "classic",
    # "authentication", "keynote") does NOT trip the fast path, while
    # env-style ALLCAPS names (REDIS_AUTH, DB_PASSWORD, API_KEY) still do
    # via the leading/trailing `_` (ngc-review 2026-06-13 round 12).
    r" (?:\b|_) (?: password | passwd | pwd | pw | pass | passphrase |"
    r"            secret | credential | login | token | bearer | auth |"
    r"            api[_-]?key | apikey | key ) (?:\b|_) |"
    # PasswordAuthentication has no boundary after "Password" (the sshd
    # directive detector keys off it) — list it explicitly so the prefilter
    # is a true superset (ngc-review 2026-06-13).
    r" passwordauthentication |"
    r" sshpass |"
    # structural credential carriers
    r" :// | @ | -----BEGIN |"
    # provider token prefixes (literal, safe as substrings)
    r" ghp_ | gho_ | ghu_ | ghs_ | ghr_ | github_pat_ | glpat- | sk- | xai- |"
    r" AKIA | AIza | xox |"
    # MN-07: Stripe key prefixes (underscore family) and a JWT's base64url
    # JSON header, which always begins "eyJ".
    r" [prs]k_(?:live|test)_ | eyJ |"
    # NOTE: denylisted literals are deliberately absent here — the prefilter
    # must not carry plaintext credentials (see _DENY_DIGESTS). Their prose
    # carriers ("password", "pw", "sshpass") already anchor the prefilter, and
    # _prefilter_hits() consults the digest denylist directly as a backstop.
    r")"
)


def _prefilter_hits(text: str) -> bool:
    """True if ``text`` MIGHT contain a secret (must over-approximate)."""
    # Hex blobs (64+) have no keyword anchor; check them cheaply too.
    if _PREFILTER_RE.search(text):
        return True
    if _CRED_RECORD_TOKEN_RE.search(text):
        return True
    return bool(_HEX_BLOB_RE.search(text))


# ── Prefilter superset contract (ngc-review 2026-06-13) ────────────────
# The fast-path prefilter in classify() MUST fire for every detector
# family, or a real secret would be silently skipped as CLEAN. To make
# the superset property mechanically verifiable (and to keep
# sample-registration coupled to pattern-registration in ONE place), every
# detector family registers a canonical positive sample here. The test
# ``test_prefilter_is_true_superset_of_every_signal`` iterates this map and
# asserts (a) _prefilter_hits(sample) is True AND (b) classify(sample) is
# not CLEAN. Adding a new pattern WITHOUT adding its sample here fails the
# test by omission only if the author also forgets the sample — so the
# canonical list below is the single source of truth reviewers check.
PREFILTER_SAMPLES: dict[str, str] = {
    "github_pat": "github_pat_" + "a" * 25,
    "github_classic": "ghp_" + "a" * 35,
    "gitlab_pat": "glpat-" + "a" * 20,
    "sk_key": "sk-" + "a" * 25,
    "stripe_key": "sk_live_" + "a" * 24,
    "jwt": "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJlLXBhcnQ",
    # REVERSED on purpose (see _validated_prefilter_samples): the aws_secret
    # detector keys on the value shape itself.
    "aws_secret": "YEKELPMAXEYCifRxPb/GNEDM7K/IMEFntUXrlaJw",
    "split_token": "token: abcdefghijklmn opqrstuvwxyz0123456789",
    "xai_key": "xai-" + "a" * 25,
    "aws_akia": "AKIA" + "B" * 16,
    "google_api": "AIza" + "a" * 35,
    "slack": "xoxb-" + "1" * 15,
    "pem_private": "-----BEGIN RSA PRIVATE KEY-----",
    "buildkite": "bkrt_" + "a" * 40,
    "cloudflare": "cfut_" + "a" * 40,
    "nvidia_api": "nvapi-" + "a" * 60,
    "groq": "gsk_" + "a" * 50,
    "docker_pat": "dckr_pat_" + "a" * 27,
    "pypi": "pypi-AgE" + "a" * 60,
    "huggingface": "hf_" + "a" * 34,
    "npm": "npm_" + "a" * 36,
    "assign": "api_key = " + "aB3" * 5,
    "conn_uri": "postgres://u:secretpass@host/db",
    "basic_auth_uri": "https://u:secretpass@host/x",
    "sshpass": "sshpass -p secret123",
    "prose_pass": "sudo password Tr0ub4&3x",
    "prose_pass_quoted": 'password is "correct horse battery"',
    "pw_kv": "pw: s3cretValue123",
    "pw_kv_root": "root pw DenylistSelfTest@NotARealSecret1",
    "env_secret": "API_TOKEN=abcdefgh1234",
    "env_secret_concat": "APIKEY=abcdefgh1234",
    "password_auth": "PasswordAuthentication yes",
    "hex64": "a" * 64,
    "fleet_literal": "DenylistSelfTest@NotARealSecret1",
    "cred_record_token": "alice/Tr0ub4dor&3",
}


def verify_prefilter_superset() -> list[str]:
    """Return the names of any registered family that violates the prefilter
    contract (should always be empty). A family VIOLATES the contract if its
    canonical sample either (a) is MISSED by the prefilter (would be skipped
    as CLEAN), or (b) does NOT classify as a secret (an inert sample that
    makes the superset check vacuous). Both properties are checked HERE in a
    single contract helper so tests cannot drift (ngc-review 2026-06-13)."""
    bad: list[str] = []
    for name, sample in _validated_prefilter_samples().items():
        if not _prefilter_hits(sample):
            bad.append(f"{name}:prefilter-miss")
        elif classify(sample).cls is SecretClass.CLEAN:
            bad.append(f"{name}:classifies-clean")
    return bad


def _validated_prefilter_samples() -> dict[str, str]:
    """PREFILTER_SAMPLES minus any sample the module ships in REVERSE.

    The AWS secret access key has the SAME shape as its own detector
    (40 base64-alphabet characters), so shipping a forward sample literal
    would put a credential-shaped string in the published sdist — exactly
    what the digest-only denylist exists to avoid. Only that family is
    stored reversed; it is flipped back here. Every other family's sample
    is used as written.
    """
    return {
        name: sample[::-1] if name in _REVERSED_SAMPLE_FAMILIES else sample
        for name, sample in PREFILTER_SAMPLES.items()
    }


# Families whose sample is stored in reverse (see _validated_prefilter_samples).
_REVERSED_SAMPLE_FAMILIES: frozenset[str] = frozenset({"aws_secret"})


# ── FB112 (2026-11-02): typed status ids inside a structured body ─────────
# Audit finding F2: a JSON status checkpoint stores ids (job_id), head/last
# SHAs, a branch name and a verdict — identifiers, not credentials. The
# generic detectors answered REDACT (hex64 / cred_record_token / prose_pass)
# or VAULT for `KEY=__NAME_API_KEY__`-style placeholder bodies, which strips
# the body (or 404s the non-root doctor). The exemption is deliberately
# narrow: ONLY a JSON object body, ONLY the typed status keys below, ONLY a
# value matching that key's strict shape, and only when the value carries no
# vault-shape content (provider tokens, connection strings, prose passwords,
# all-caps assignments, denylisted literals). A real secret under any key —
# including an allowlisted one — keeps matching, so the vault stays sealed.
_STATUS_SHA_VALUE_RE = re.compile(r"(?i)^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_STATUS_UUID_VALUE_RE = re.compile(r"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
# Bounded identifier slug: job_review ids like "J-ab12cd34" or hash-like ids;
# 3+ chars, no whitespace, no separators that would end a JSON string early.
_STATUS_ID_VALUE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.:/-]{2,64}$")
_STATUS_BRANCH_VALUE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_./-]{0,127}$")
_STATUS_WORD_VALUE_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_. -]{0,63}$")

# key regex | allowed value shapes. `v` names the RAW (still-escaped) value
# span; it is decoded and then validated, so the blanked region always covers
# the full raw value the way it is stored.
_STATUS_TYPED_FIELDS: tuple[tuple[re.Pattern[str], tuple[re.Pattern[str], ...]], ...] = (
    (
        re.compile(r'"(?i:job_id)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_SHA_VALUE_RE, _STATUS_UUID_VALUE_RE, _STATUS_ID_VALUE_RE),
    ),
    (
        # any sha-suffixed key ("head_sha", "last_good_head_sha", "tree_sha")
        re.compile(r'"(?i:[\w.-]*sha)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_SHA_VALUE_RE,),
    ),
    (
        re.compile(r'"(?i:branch)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_BRANCH_VALUE_RE,),
    ),
    (
        re.compile(r'"(?i:verdict)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_WORD_VALUE_RE,),
    ),
    (
        re.compile(r'"(?i:phase)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_WORD_VALUE_RE,),
    ),
    (
        re.compile(r'"(?i:reviewer_model)"\s*:\s*"(?P<v>(?:[^"\\]|\\.)*)"'),
        (_STATUS_WORD_VALUE_RE,),
    ),
)

# Detector families that must NEVER be exempted: their span alone escalates
# to VAULT (or anchors a denylist hit). The generic hex64 / cred-record-token
# families are deliberately NOT in this list — the whole point of the
# allowance is that ids and long hex digest VALUES are not credentials, and
# branch/ref half-slugs are (as the module already documents for 40-hex
# SHAs) not passwords.
_VAULT_SHAPES: tuple[re.Pattern[str], ...] = ()


def _collect_vault_shapes() -> None:
    """Gather every VAULT-capable detector pattern once (import time)."""
    global _VAULT_SHAPES
    shapes = [pat for _, pat in _HIGH_CONFIDENCE]
    shapes.extend(
        (
            _CONN_URI_RE,
            _BASIC_AUTH_URI_RE,
            _SSHPASS_RE,
            _ENV_SECRET_RE,
            _PROSE_PASS_RE,
            _PW_KV_RE,
            # MN-07: an AWS secret access key under an exempted status key
            # must not be blanked by the FB112 allowance.
            _AWS_SECRET_RE,
        )
    )
    _VAULT_SHAPES = tuple(shapes)


_collect_vault_shapes()


def _value_carries_vault_shape(value: str) -> bool:
    """True if an allowlist candidate value is (or anchors) a real credential.

    Checked on the DECODED value, so an escaped (`\u0041`) carrier cannot
    sneak past its type regex while keeping its vault shape. Denylist hits
    are checked first: a denylisted literal vaults wherever it appears, so it
    must never be exempted even though its shape may look like an id.
    """
    if _is_denylisted(value):
        return True
    return any(pat.search(value) for pat in _VAULT_SHAPES)


def _status_exempt_spans(text: str) -> list[tuple[int, int]]:
    """Fake-value spans to blank inside ONE structured JSON status body.

    Returns [] unless the WHOLE body parses as a single JSON object
    (``json.loads`` -> dict), so ordinary prose keeps the exact behavior it
    had. Each returned span covers the RAW value of an allowlisted typed
    status field (never the key, delimiter or the rest of the body). Values
    are validated per key, and vault-shaped values are refused, so real
    secrets still classify and vault exactly as before.
    """
    try:
        doc = load_stored_json(text)
    except (TypeError, ValueError):
        return []
    if not isinstance(doc, dict):
        return []
    spans: list[tuple[int, int]] = []

    def _covered(start: int, end: int) -> bool:
        return any(s <= start and end <= e for s, e in spans)

    for key_re, value_res in _STATUS_TYPED_FIELDS:
        for mo in key_re.finditer(text):
            raw = mo.group("v")
            try:
                value = load_stored_json('"' + raw + '"')
            except ValueError:
                value = raw
            if not isinstance(value, str) or not any(r.match(value) for r in value_res):
                continue
            if _value_carries_vault_shape(value):
                continue
            start, end = mo.start("v"), mo.end("v")
            if _covered(start, end):
                continue
            spans.append((start, end))
    return spans


def classify(content: str | None) -> SecretFinding:
    """Classify memory content into CLEAN / REDACT / VAULT.

    Two distinct outcomes for credentials:

    * A memory that is PREDOMINANTLY a credential record (a header like
      "INFRASTRUCTURE CREDENTIALS" / "🔑 Credential", or several distinct
      credential spans) -> VAULT (moved to the excluded namespace).
    * A memory with an INCIDENTAL credential span in otherwise-useful
      prose -> REDACT (stays in its namespace; span masked at retrieval).

    Spans are ALWAYS collected for every credential match (token-shape OR
    prose) so redact-at-retrieval can mask them even on a VAULT-miss.
    """
    finding = SecretFinding()
    if not content:
        return finding
    text = str(content)

    # Fast path: no secret-ish marker anywhere -> CLEAN without running the
    # full pattern battery (perf — see _prefilter_hits).
    if not _prefilter_hits(text):
        return finding

    # FB112 (2026-11-02): blank the typed status ids of a structured JSON
    # body so the detectors below never fire on them. Blanks keep the SAME
    # length, so every span collected on the blanked text keeps its original
    # coordinates; a value that carries vault-shape content (or fails its
    # type check) is never blanked, so real secrets keep vaulting everywhere.
    for _s, _e in _status_exempt_spans(text):
        text = text[:_s] + " " * (_e - _s) + text[_e:]

    cred_span_count = 0  # distinct credential spans -> "predominantly" signal

    # 0. Explicit fleet-literal denylist → VAULT, always mask.
    for _dstart, _dend in _iter_denylisted(text):
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("fleet_literal")
        finding.spans.append((_dstart, _dend))
        cred_span_count += 1

    # 1. High-confidence token shapes → VAULT.
    for name, pat in _HIGH_CONFIDENCE:
        for mo in pat.finditer(text):
            _escalate(finding, SecretClass.VAULT)
            finding.reasons.append(name)
            finding.spans.append((mo.start(), mo.end()))
            cred_span_count += 1

    # 1b. Split / unanchored credential values (MN-07).
    # The AWS secret access key has a fixed issued shape and no
    # non-credential use → VAULT. A token reassembled from whitespace-
    # separated fragments is a wrapped credential in prose → REDACT its
    # whole run (no fragment left behind).
    for mo in _AWS_SECRET_RE.finditer(text):
        # A bare 40-char base64 run is also the shape of a git SHA-1 in a
        # hex-only digest ("commit a1b2..."), so the same 30-char sha/commit
        # context window the hex-blob detector uses exempts it — a commit
        # reference is prose, not a credential.
        window = text[max(0, mo.start() - 30) : mo.start()]
        if _SHA_CONTEXT_RE.search(window):
            continue
        # A 40-hex run is a SHA-1 wherever it sits ("main <sha> (approved)",
        # "commits=[<sha>, <sha>]"): a secret access key is drawn from the
        # 64-symbol base64 alphabet, so one that is all hex has odds of
        # (16/64)^40. Likewise a key carries both cases, and a path-like
        # run of words joined by "/" is a path.
        if not _aws_secret_shaped(mo.group(0)):
            continue
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("aws_secret")
        finding.spans.append((mo.start(), mo.end()))
        cred_span_count += 1
    for start, end in _iter_split_token_spans(text):
        _escalate(finding, SecretClass.REDACT)
        finding.reasons.append("split_token")
        finding.spans.append((start, end))

    # 2. Generic key/value assignments.
    for mo in _ASSIGN_RE.finditer(text):
        value = mo.group(3)
        if _value_is_secret_grade(value):
            _escalate(finding, SecretClass.VAULT)
            finding.reasons.append(f"assign:{mo.group(1).lower()}")
            finding.spans.append((mo.start(3), mo.end(3)))
            cred_span_count += 1
        elif _weak_assign_worth_redacting(mo.group(1), value):
            _escalate(finding, SecretClass.REDACT)
            finding.reasons.append(f"assign-weak:{mo.group(1).lower()}")
            finding.spans.append((mo.start(3), mo.end(3)))
        # else: a weak NON-secret value after a secret-ish word
        # ("pass = true", "login: user", "token: enabled") — common
        # config/prose, NOT a credential. Leave CLEAN (ngc-review
        # 2026-06-13 FP fix).

    # 3. Connection strings + basic-auth URLs (always carry a live secret).
    for name, pat in (("conn_uri", _CONN_URI_RE), ("basic_auth_uri", _BASIC_AUTH_URI_RE)):
        for mo in pat.finditer(text):
            _escalate(finding, SecretClass.VAULT)
            finding.reasons.append(name)
            finding.spans.append((mo.start(), mo.end()))
            cred_span_count += 1

    # 4. sshpass -p <value> → VAULT (inline plaintext password).
    for mo in _SSHPASS_RE.finditer(text):
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("sshpass")
        finding.spans.append((mo.start(2), mo.end(2)))
        cred_span_count += 1

    # 5. NO-colon prose password ("sudo password X", "root pw X", "pw: X").
    for name, pat in (("prose_pass", _PROSE_PASS_RE), ("pw_kv", _PW_KV_RE)):
        for mo in pat.finditer(text):
            if name == "prose_pass":
                # Explicit value-group selection (ngc-review 2026-06-13):
                # group 2 = opening quote (truthy => quoted), group 3 =
                # quoted-inner value, group 4 = bare value. Do NOT rely on
                # lastindex — pick the value group directly.
                quoted = bool(mo.group(2))
                vgroup = 3 if quoted else 4
                value = mo.group(vgroup)
                if _TALLY_VALUE_RE.match(value):
                    # FB112: a numeric pass/fail tally ("tests pass 412/412",
                    # "97.3%", "4895|2") is a count, not a password value.
                    continue
                if not (quoted or _prose_value_is_credential(value)):
                    continue
            else:  # pw_kv: group 1 = opt quote, group 2 = value (explicit,
                # not lastindex, which is engine-fragile — ngc-review 2026-06-13)
                vgroup = 2
                value = mo.group(vgroup)
                if _PLACEHOLDER_RE.match(value) or value.lower() in _PROSE_STOPWORDS:
                    continue
            # A fleet literal or secret-grade value → VAULT; else REDACT span.
            if _is_denylisted(value) or _value_is_secret_grade(value):
                _escalate(finding, SecretClass.VAULT)
                cred_span_count += 1
            else:
                _escalate(finding, SecretClass.REDACT)
            finding.reasons.append(name)
            finding.spans.append((mo.start(vgroup), mo.end(vgroup)))

    # 6. Bare credential-record token: "alice/Tr0ub4dor&3" or
    # "alice:Tr0ub4dor&3". On its own this is a redactable credential span;
    # when paired with a credential-record header it escalates below.
    for mo in _CRED_RECORD_TOKEN_RE.finditer(text):
        # Group 1 = left half ("live", "alice"), group 2 = separator, group 3
        # = the password/slug. The left half matters: a git ref prefix lives
        # THERE (review finding).
        if not _record_password_is_credential(mo.group(3), user=mo.group(1)):
            continue
        _escalate(finding, SecretClass.REDACT)
        finding.reasons.append("cred_record_token")
        finding.spans.append((mo.start(3), mo.end(3)))
        cred_span_count += 1

    # 7. .env-style ALLCAPS secret assignment with a long value → VAULT.
    for mo in _ENV_SECRET_RE.finditer(text):
        value = mo.group(3)
        if _PLACEHOLDER_RE.match(value):
            continue
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("env_secret")
        finding.spans.append((mo.start(3), mo.end(3)))
        cred_span_count += 1

    # 8. PasswordAuthentication directive → REDACT (security-posture span).
    for mo in _PWAUTH_RE.finditer(text):
        _escalate(finding, SecretClass.REDACT)
        finding.reasons.append("password_auth")
        finding.spans.append((mo.start(), mo.end()))

    # 9. Long hex blobs (64+) without SHA/commit context → REDACT span only.
    for mo in _HEX_BLOB_RE.finditer(text):
        window = text[max(0, mo.start() - 30) : mo.start()]
        if _SHA_CONTEXT_RE.search(window):
            continue
        _escalate(finding, SecretClass.REDACT)
        finding.reasons.append("hex64")
        finding.spans.append((mo.start(), mo.end()))

    # 10. Credential-RECORD escalation. A memory headed by a credential
    # marker ("INFRASTRUCTURE CREDENTIALS", "🔑 Credential", "SSH ACCESS
    # PATTERNS", "root login password") that ALSO carries >=1 credential
    # span is PREDOMINANTLY a credential record → VAULT the whole memory,
    # not just redact a span. Multiple distinct credential spans (>=2)
    # likewise signal a credential record even without a header.
    if _CRED_RECORD_RE.search(text) and (cred_span_count >= 1 or finding.spans):
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("cred_record")
    elif cred_span_count >= 2:
        _escalate(finding, SecretClass.VAULT)
        finding.reasons.append("multi_span")

    return finding


def redact(content: str | None, spans: Sequence[Tuple[int, int]] | None = None) -> str:
    """Mask the given spans in content with ``[REDACTED]``.

    Spans are clamped to ``[0, len(content)]``, dropped if empty/inverted,
    sorted, and overlapping/adjacent spans merged BEFORE replacement, so
    overlapping detector matches (e.g. a fleet literal inside a larger
    assignment span) collapse to a single ``[REDACTED]`` with no duplicated
    or partially-unredacted text (ngc-review 2026-06-13).

    Complete private-key blocks are ALWAYS supplemented (CROSS-01): the
    fence-to-fence spans from :func:`private_key_spans` join the caller's
    spans even when that list is empty or ``None``, so a caller with no
    recorded spans still masks the whole block — header-only or absent
    span metadata can never leave the encoded body in the output.

    ``spans`` is a ``Sequence`` of ``(start, end)`` pairs or ``None``:
    ``None`` (or an empty sequence) means "no caller-supplied spans"; the
    function falls back to the private-key supplement alone. (Not
    ``Optional[List[...]]``: ``None`` is not a list, and a tuple is valid
    input too.) ``content`` being ``None`` or empty returns an empty
    string (no ``TypeError`` from slicing).
    """
    if content is None:
        return ""
    if not content:
        return ""
    n = len(content)
    caller_spans = spans if spans is not None else []
    norm: list[tuple[int, int]] = []
    for s, e in [*(caller_spans), *private_key_spans(content)]:
        cs, ce = max(0, min(s, n)), max(0, min(e, n))
        if ce > cs:
            norm.append((cs, ce))
    if not norm:
        return content
    merged: list[list[int]] = []
    for s, e in sorted(norm):
        if merged and s <= merged[-1][1]:  # overlap OR adjacency -> coalesce
            merged[-1][1] = max(merged[-1][1], e)
        else:
            merged.append([s, e])
    out = content
    for s, e in reversed(merged):  # right-to-left keeps earlier offsets valid
        out = out[:s] + "[REDACTED]" + out[e:]
    return out


def redact_content(content: str | None) -> str:
    """Classify ``content`` and mask every credential span it contains.

    This is the redact-at-retrieval entry point: the default (non-root /
    non-include_secrets) read path runs returned content through this so
    any credential span — whether it belongs to a memory that should have
    been vaulted but was missed, or an incidental span in a legitimately
    CLEAN/REDACT memory — is masked ``[REDACTED]`` before leaving the
    server. CLEAN content with no spans passes through untouched.
    """
    if not content:
        return content or ""
    finding = classify(content)
    if not finding.spans:
        return content
    return redact(content, finding.spans)


def _stored_spans(metadata: Any, *fields: str) -> list[tuple[int, int]] | None:
    """Extract recorded spans for fields that share the same coordinates.

    An empty list means no recorded spans. ``None`` means the metadata could
    not be read within the limits.
    """
    metadata = read_metadata(metadata)
    if metadata is UNREADABLE_METADATA:
        return None
    if not isinstance(metadata, Mapping):
        return []
    recorded = metadata.get("secret_redact_fields")
    span_lists = [recorded.get(field) for field in fields] if isinstance(recorded, Mapping) else []
    if "content" in fields:
        span_lists.append(metadata.get("secret_redact_spans"))
    return [
        (entry[0], entry[1])
        for spans in span_lists
        if isinstance(spans, list)
        for entry in spans
        if isinstance(entry, (list, tuple)) and len(entry) == 2 and type(entry[0]) is int and type(entry[1]) is int
    ]


def private_key_spans(content: str) -> list[tuple[int, int]]:
    """Complete private-key spans supplement stored classification metadata.

    One span per block, from the opening fence through the matching closing
    fence (or end of text when the terminator is missing). Stored ingest
    spans can predate the complete-block detector and cover only the header
    line; these spans bound the full block so no body byte survives.
    """
    return [match.span() for match in _PEM_PRIVATE_RE.finditer(content)]


def redact_for_transfer(content: str | None, metadata: Any, *fields: str) -> str:
    """Mask recorded and current spans together on the original text.

    Fields may share coordinates only when they contain identical text.
    """
    if not content:
        return ""
    spans = _stored_spans(metadata, *fields)
    if spans is None:
        return "[REDACTED]"
    return redact(content, [*spans, *classify(content).spans])


def redact_transfer_field(row: Mapping[str, Any], field: str) -> str:
    """Redact a row's text field and honor spans from identical copies."""
    return redact_text_from_row(row.get(field), row, field)


def redact_recall_text(row: Mapping[str, Any]) -> str:
    """Mask the chosen context text while its original fields are available."""
    if not row.get("variant_used"):
        return redact_transfer_field(row, "content")
    return redact_text_from_row(
        row["content"],
        {
            **dict(row),
            "content": row["raw_content"],
            "stored_compressed_content": row.get("stored_compressed_content"),
        },
        "compressed_content",
    )


def redact_text_from_row(value: str | None, row: Mapping[str, Any], *fields: str) -> str:
    """Mask selected text using the coordinates of its source and identical copies.

    A compression candidate has no field of its own. Like a selected variant
    without recorded spans, it needs the parent check for derived text.
    """
    if not value:
        return ""
    stored = row["stored_compressed_content"] if "stored_compressed_content" in row else row.get("compressed_content")
    copies = ("content", "verbatim_content", "compressed_content")
    identical = tuple(
        name for name in copies if name not in fields
        and (stored if name == "compressed_content" else row.get(name)) == value
    )
    metadata = row.get("metadata")
    if metadata is None:
        metadata = row.get("metadata_json")
    if (
        stored != value
        and ("compressed_content" in fields or (not fields and row.get("compressed_content") == value))
        and _stored_spans(metadata, "compressed_content")
    ):
        # Recorded coordinates apply only to the stored compressed copy.
        return "[REDACTED]"
    if (not fields or "compressed_content" in fields) and not _stored_spans(metadata, *fields, *identical):
        masked = redact_derived_text(str(value), row)
        return "[REDACTED]" if masked is None else masked
    return redact_for_transfer(str(value), metadata, *fields, *identical)


def redact_derived_text(value: str | None, *sources: Mapping[str, Any]) -> str | None:
    """Mask identical copies using their source coordinates and withhold other protected text."""
    if not value:
        return value
    fields = ("content", "verbatim_content", "compressed_content")
    spans = list(classify(value).spans)
    for row in sources:
        metadata = row.get("metadata")
        if metadata is None:
            metadata = row.get("metadata_json")
        metadata = read_metadata(metadata)
        for name in fields:
            text = row.get(name)
            if name == "compressed_content" and "stored_compressed_content" in row:
                text = row["stored_compressed_content"]
            recorded = _stored_spans(metadata, name)
            if recorded is None:
                return None
            if text == value:
                spans.extend(recorded)
            elif recorded or (text and classify(text).spans):
                return None
    return redact(value, spans)


def redact_field_with_stored(content: str | None, metadata: Any, field_name: str, *identical_fields: str) -> str:
    """Mask recorded and current spans on the original text.

    Identical copies share coordinates. Unreadable metadata yields a single
    redaction token. A current clean marker lets a reader skip classification when
    there are no recorded spans.
    """
    if not content:
        return content or ""
    metadata = read_metadata(metadata)
    fields = (field_name, *identical_fields)
    spans = _stored_spans(metadata, *fields)
    if spans is None:
        return "[REDACTED]"
    if spans and _spans_mask_anything(content, spans):
        return redact(content, [*spans, *classify(content).spans])
    if all(is_clean_under_current_classifier(metadata, field) for field in fields):
        return content
    return redact_content(content)


def clean_marker_fields(
    field_names: List[str] | Tuple[str, ...],
) -> dict[str, int]:
    """Build the server-side "clean under classifier vN" marker for ``field_names``.

    Returns the map stored under ``metadata[SECRET_CLEAN_MARKER_KEY]``:
    ``{field_name: SECRET_CLASSIFIER_VERSION}``. Only fields the classifier
    actually examined and found CLEAN may be listed — a field that was not
    supplied (``None``) is not a CLEAN verdict and must be left out.
    """
    return {name: SECRET_CLASSIFIER_VERSION for name in field_names}


def is_clean_under_current_classifier(metadata: Any, field_name: str) -> bool:
    """Whether ``metadata`` records ``field_name`` as CLEAN under this classifier.

    Every check fails closed: a missing/malformed marker, a foreign
    classifier version, or an unparsable metadata blob all return False, so
    the caller recomputes rather than trusting an unknown verdict.
    """
    metadata = read_metadata(metadata)
    if not isinstance(metadata, Mapping):
        return False
    marker = metadata.get(SECRET_CLEAN_MARKER_KEY)
    if not isinstance(marker, dict):
        return False
    stamped = marker.get(field_name)
    # bool is an int subclass; ``True`` must never be read as version 1.
    if isinstance(stamped, bool) or not isinstance(stamped, int):
        return False
    return stamped == SECRET_CLASSIFIER_VERSION


def _spans_mask_anything(content: str, spans: list[tuple[int, int]]) -> bool:
    """Whether ``spans`` would actually replace any character of ``content``."""
    length = len(content)
    for start, end in spans:
        if max(0, min(end, length)) > max(0, min(start, length)):
            return True
    return False
