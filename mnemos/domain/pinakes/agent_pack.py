"""Agent-pack export domain core (V8-P10 J1).

Pure Python over repository row mappings: no persistence, no routes, no
driver imports. The one function a transport calls is
:func:`assemble_pack`. It takes rows the caller already read (a record
window, plus claims and provenance rows at tier 2) and composes, in a fixed
order the caller cannot reorder or skip:

1. the namespace fence (the read paths' own ``resolve_read_scope``) and the
   vault-namespace exclusion;
2. the per-record gates: vault namespace, lifecycle state and stale marker,
   permission document, source vault state;
3. rendering with the retrieval redaction gate
   (:func:`mnemos.core.secret_detection.redact_content`) applied to every
   free-text field, and Markdown structure neutralized;
4. the per-entry size bound (an over-size entry is skipped and counted);
5. the canonical byte-order sort by slug and the record bound
   (``truncated`` is reported, never hidden);
6. path-safe, collision-free file names;
7. the entry table, ``INDEX.md``, the manifest and the pack digest, with
   the total size bound.

The design is ``docs/design/AGENT_PACK_EXPORT.md`` sections 3.1 to 3.9.
This module covers the pure core only: reading rows, writing files and the
REST, MCP and CLI transports are later jobs.

Work is bounded three ways. A text field over 32 KiB, a record whose fields
total over 256 KiB (checked by a cheap size sum before any masking) or an
unbroken word run over 128 characters skips only that record
(``field_too_large``). Across the whole export, a work budget (default 6 MiB units; env
``MNEMOS_AGENT_PACK_MAX_WORK_BYTES``, hard cap 64 MiB) counts every record,
including ones skipped later. A unit is one byte sent to masking, plus 8 per
word and 100 per credential keyword or token prefix, counted on the text and
on its normalized form. Charging happens before any masking. One record may
spend at most 25% of the budget (``record_too_costly``, counted, the rest of
the export goes on). When the budget is spent, processing stops, the pack is
``truncated`` and the rest are counted as ``budget_exhausted``. Records are
processed in slug order, so a few hostile low-slug records can use up the
budget and starve later ones: deterministic, and the per-record share bounds
how much any one record can take. Measured worst cases on the build host
(200 records at the field caps, 4 claims each, default budget): about 4.3 s
for ``api_key`` text and about 9.5 s for random 6-letter words split by
spaces and newlines; skipped-only hostile records cost well under 5 s.

Hashing uses fixed domain-separation prefixes so an entry hash can never be
confused with a pack digest. The stored record ``content_hash`` must be 64
lowercase hex characters and is passed through exactly as stored.

Credential masking has two layers. Every free-text value (and every string
inside a structured value, before it is serialized) is first masked by a
supplementary layer in this module, then by the shared read-path helper
:func:`mnemos.core.secret_detection.redact_content`. The supplementary layer
covers: ``scheme://user:secret@host`` URLs (empty user included),
``Authorization:`` values and ``Bearer <token>``, ``password``, ``passwd``,
``pwd``, ``secret``, ``token``, ``api_key``, ``apikey``, ``authorization``,
``credential``, ``private_key``, ``access_key``, ``connection_string``,
``dsn`` and ``jwt`` keys followed by ``=``, ``:`` or their URL-encoded forms
(``%3D``, ``%3A``), quoted JSON values, an unterminated quote (masked to the
end of the line) and a value wrapped onto the next line after the
separator. A detection copy of each field (character references decoded,
NFKC, common Cyrillic and Greek look-alikes folded, invisible characters,
emphasis marks, backticks, backslashes, ``_`` and ``-`` removed) catches a
keyword split by markup, escapes, a soft hyphen or an entity; when it finds
a credential the whole field is returned in that normalized form with the
value masked. A structured value is masked wholesale under any key that
contains one of ``password``, ``passwd``, ``pwd``, ``secret``, ``token``,
``apikey``, ``authorization``, ``auth``, ``bearer``, ``jwt``,
``credential``, ``privatekey``, ``accesskey``, ``session``, ``cookie``,
``dsn`` or ``connectionstring`` after the same folding (so a key such as
``author`` is masked too: over-masking is the safe side). Records whose slug
is flagged are skipped: by either layer, in upper case, in the detection
form, as a keyword followed by a separator and a value (``password-<value>``,
``secret/<value>``), or as a lowercased token shape.

Masking time is bounded. The key/value scan is one linear pass and every
other pattern has bounded or non-overlapping repetition. The shared helper is
not linear, so a text field over ``AGENT_PACK_MAX_FIELD_BYTES`` (32 KiB, in
UTF-8 bytes, also after the detection copy grows it), fields of one record
together over ``AGENT_PACK_MAX_RECORD_INPUT_BYTES``, and an unbroken run of
word characters, ``.`` or ``-`` over ``AGENT_PACK_MAX_WORD_RUN`` make the
record unreadable with the typed reason ``field_too_large`` before any
masking work. Nothing is truncated. A value that raises while it is masked
or rendered (a deeply nested looking string, an integer past 63 bits, an
instant with no UTC form, a lone surrogate) skips only its own record as
``record_unreadable``.

Known limits: an unquoted value containing spaces is masked only up to the
first space; a keyword split across lines, or written in natural language
("set the secret to X"), is not recognized; look-alike letters outside the
folded Cyrillic and Greek set, base64 and double encodings (``%253D``,
``&amp;#61;``) are not decoded; a bare token with no key or ``Bearer`` context
is left to the shared helper; a slug is flagged only when a detector
recognizes it; automatic links of plain URLs are not neutralized.
"""

from __future__ import annotations

import builtins
import hashlib
import html
import json
import logging
import re
import sys
import unicodedata
from collections import Counter
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pydantic import ValidationError

from mnemos._version import __version__ as _PRODUCER_VERSION
from mnemos.core.auth_context import UserContext
from mnemos.core.config import (
    AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP,
    AGENT_PACK_MAX_FIELD_BYTES,
    AGENT_PACK_MAX_RECORD_INPUT_BYTES,
    AGENT_PACK_MAX_WORD_RUN,
    AGENT_PACK_MAX_WORK_HARD_CAP,
    AGENT_PACK_RECORD_WORK_SHARE_PERCENT,
    AGENT_PACK_WORK_PER_ANCHOR,
    AGENT_PACK_WORK_PER_WORD,
    AGENT_PACK_MAX_RECORDS_HARD_CAP,
    AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP,
    agent_pack_limits,
    agent_pack_work_limit,
)
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_content
from mnemos.core.security import is_root, should_frame_data
from mnemos.domain.pinakes import normalize_slug
from mnemos.domain.pinakes.tiered_read import (
    OPEN_VAULT_STATES,
    SERVABLE_STATES,
    resolve_read_scope,
)

# -- Constants ---------------------------------------------------------------

#: The format version this module produces and verifies.
AGENT_PACK_FORMAT = "agent-pack-v1"

#: The tier vocabulary, matching the V8-P04 read verb.
PACK_TIERS: tuple[int, ...] = (0, 1, 2)

#: Longest derived file name (without ``.md``), in UTF-8 bytes.
AGENT_PACK_MAX_NAME_BYTES = 96

#: Directory every entry lives in, one level deep.
ENTRIES_DIR = "entries"

#: Number of 16-character windows of a slug digest the fallback may use.
_FALLBACK_WINDOWS = 4

# Domain-separation prefixes. Each hash in this module starts with its own.
_ENTRY_HASH_DOMAIN = b"mnemos.agent-pack.v1.entry\n"
_PACK_DIGEST_DOMAIN = b"mnemos.agent-pack.v1.pack-digest\n"

# Per-record skip reasons (design section 4).
REASON_UNSERVABLE_STATE = "unservable_state"
REASON_STALE = "stale"
REASON_VAULT_NAMESPACE = "vault_namespace"
REASON_PERMISSION_DENIED = "permission_denied"
REASON_PERMISSION_UNREADABLE = "permission_unreadable"
REASON_SOURCE_VAULTED = "source_vaulted"
REASON_ENTRY_TOO_LARGE = "entry_too_large"
#: A record whose stored fields cannot be rendered faithfully is skipped
#: rather than guessed at (fail closed). Not in the design vocabulary: it
#: names the failure the design describes as "malformed or ambiguous".
REASON_RECORD_UNREADABLE = "record_unreadable"
#: A record whose slug looks like a credential is skipped, so the slug never
#: reaches a file name, the manifest or the index.
REASON_SLUG_FLAGGED = "slug_flagged"
#: A record with a text field over ``AGENT_PACK_MAX_FIELD_BYTES`` (or whose
#: fields together pass ``AGENT_PACK_MAX_RECORD_INPUT_BYTES``) is skipped
#: before any masking work, never truncated.
REASON_FIELD_TOO_LARGE = "field_too_large"
#: The export spent its masking work budget: the records not yet processed
#: are counted under this reason and the pack is marked truncated.
REASON_BUDGET_EXHAUSTED = "budget_exhausted"
#: One record alone would spend more than its share of the work budget.
REASON_RECORD_TOO_COSTLY = "record_too_costly"

# Export rejection reasons (design section 4).
REASON_SCOPE_DENIED = "scope_denied"
REASON_PACK_TOO_LARGE = "pack_too_large"
REASON_NAME_COLLISION = "name_collision"
REASON_UNKNOWN_FORMAT = "unknown_format"
REASON_INVALID_ARGUMENT = "invalid_argument"

# Verify drift codes (design section 3.9).
DRIFT_MISSING_ENTRY = "missing_entry"
DRIFT_EXTRA_FILE = "extra_file"
DRIFT_HASH_MISMATCH = "hash_mismatch"
DRIFT_DIGEST_MISMATCH = "digest_mismatch"
DRIFT_UNSAFE_NAME = "unsafe_name"
DRIFT_UNKNOWN_FORMAT = "unknown_format"
DRIFT_BAD_CONTENT_HASH = "bad_content_hash"
DRIFT_SLUG_FLAGGED = "slug_flagged"

#: Names the pack itself uses; an entry stem may not equal one, with or
#: without the ``.md`` extension.
_RESERVED_STEMS: frozenset[str] = frozenset({"entries", "manifest.json", "index.md"})

#: Windows device names. A name is refused when the part before its FIRST dot
#: is one of these, whatever extension follows. ``com0`` and ``lpt0`` are
#: included and so are the superscript digit forms (``com\u00b9`` and so on),
#: which Windows also treats as devices; the name character set refuses
#: those anyway, so they are listed only to keep the intent in one place.
#: ``com10`` and above are not reserved on any supported Windows release, so
#: they stay allowed.
_DEVICE_NAMES: frozenset[str] = frozenset(
    {
        "con",
        "prn",
        "aux",
        "nul",
        *(f"com{d}" for d in "0123456789\u00b9\u00b2\u00b3"),
        *(f"lpt{d}" for d in "0123456789\u00b9\u00b2\u00b3"),
    }
)

_NAME_PATTERN = re.compile(r"[a-z0-9._-]+")
_HEX64 = re.compile(r"[0-9a-f]{64}")

#: Permission scopes that keep a record inside the namespace fence. ``public``
#: is the spelling the compiled-record contract fixtures use; it widens
#: nothing past the namespace the export already fenced.
_NAMESPACE_SCOPES = frozenset({"namespace", "public"})

#: Source ``vault_state`` values that pass the source gate. Defined once in
#: :mod:`mnemos.domain.pinakes.tiered_read` (``OPEN_VAULT_STATES``) so the
#: live tiered read and this export cannot drift; anything else, including a
#: value neither module knows, skips the record.
_OPEN_VAULT_STATES = OPEN_VAULT_STATES


# -- Typed errors --------------------------------------------------------------


class AgentPackError(Exception):
    """Base of the agent-pack error family. ``reason`` is the stable code."""

    reason: str = REASON_INVALID_ARGUMENT

    def __init__(self, message: str, *, reason: str | None = None, **measured: Any) -> None:
        super().__init__(message)
        if reason is not None:
            self.reason = reason
        self.measured: dict[str, Any] = dict(measured)


class AgentPackArgumentError(AgentPackError):
    """A caller argument is malformed or outside its bound."""

    reason = REASON_INVALID_ARGUMENT


class AgentPackScopeError(AgentPackError):
    """The caller may not export the requested namespace."""

    reason = REASON_SCOPE_DENIED


class AgentPackTooLargeError(AgentPackError):
    """The pack cannot honor a size bound; ``measured`` carries the sizes."""

    reason = REASON_PACK_TOO_LARGE


class AgentPackNameError(AgentPackError):
    """A file name or entry path breaks the section 3.5 rules."""

    reason = DRIFT_UNSAFE_NAME


class AgentPackCollisionError(AgentPackNameError):
    """No safe, unused name could be derived for a slug."""

    reason = REASON_NAME_COLLISION


class _RecordUnreadable(AgentPackError):
    """Internal: one record cannot be rendered; the record is skipped."""

    reason = REASON_RECORD_UNREADABLE


class _SlugFlagged(_RecordUnreadable):
    """Internal: the slug looks like a credential; the record is skipped."""

    reason = REASON_SLUG_FLAGGED


# -- Normalization (section 3.8) -----------------------------------------------


def normalize_instant(value: Any) -> str | None:
    """Return canonical UTC instant text, ``YYYY-MM-DDTHH:MM:SS.ffffffZ``.

    Accepts ``None`` (returns ``None``), a ``datetime`` (naive is taken as
    UTC, aware is converted to UTC) or an ISO 8601 string. Anything else,
    text that is not an instant, or an instant with no UTC form (an offset
    that pushes it outside years 1 to 9999) raises
    :class:`AgentPackArgumentError`. The year is always four digits.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise AgentPackArgumentError("instant must not be empty text")
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise AgentPackArgumentError("value is not an ISO 8601 instant") from exc
    else:
        raise AgentPackArgumentError(f"instant must be text or datetime, got {type(value).__name__}")
    try:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
    except (OverflowError, ValueError, TypeError) as exc:
        # An instant near year 1 or 9999 with an offset has no UTC form.
        raise AgentPackArgumentError("instant is out of range") from exc
    return (
        f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"
    )


def normalize_decimal(value: Any) -> str | None:
    """Return the shortest round-trip text of a finite number.

    ``None`` returns ``None``; ``int``, ``float``, ``Decimal`` and numeric
    text are rendered through ``float`` so every engine's native type gives
    the same text. A ``bool``, a non-number, NaN or an infinity raises
    :class:`AgentPackArgumentError`.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise AgentPackArgumentError("number must not be a bool")
    if isinstance(value, (int, float, Decimal)):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        try:
            number = Decimal(text)
        except ArithmeticError as exc:
            raise AgentPackArgumentError("value is not a number") from exc
    else:
        raise AgentPackArgumentError(f"number expected, got {type(value).__name__}")
    try:
        as_float = float(number)
    except (OverflowError, ValueError) as exc:
        raise AgentPackArgumentError("number is out of range") from exc
    if as_float != as_float or as_float in (float("inf"), float("-inf")):
        raise AgentPackArgumentError("number must be finite")
    return repr(as_float)


def canonical_json(obj: Any) -> str:
    """Canonical JSON: sorted keys, compact separators, no NaN or Infinity."""
    try:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise AgentPackArgumentError("value is not canonical-JSON safe") from exc


def _utf8(text: str) -> bytes:
    if not isinstance(text, str):
        raise AgentPackArgumentError("text expected")
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise AgentPackArgumentError("text is not encodable as UTF-8") from exc


def _utf8_key(text: str) -> bytes:
    return text.encode("utf-8", errors="surrogatepass")


def _sorted_text(values: Sequence[str]) -> list[str]:
    """Sort strings in canonical UTF-8 code-point order."""
    return sorted(values, key=_utf8_key)


# -- Hashes (section 3.7) ------------------------------------------------------


def compute_entry_sha256(content: str) -> str:
    """Hash an entry file's exact UTF-8 bytes under the entry domain prefix."""
    return hashlib.sha256(_ENTRY_HASH_DOMAIN + _utf8(content)).hexdigest()


def compute_pack_digest(manifest: Mapping[str, Any]) -> str:
    """Hash the canonical JSON of ``manifest`` minus ``pack_digest``.

    Uses the pack-digest domain prefix, distinct from the entry prefix.
    """
    if not isinstance(manifest, Mapping):
        raise AgentPackArgumentError("manifest must be a mapping")
    body = {k: v for k, v in manifest.items() if k != "pack_digest"}
    return hashlib.sha256(_PACK_DIGEST_DOMAIN + _utf8(canonical_json(body))).hexdigest()


# -- Safe names (section 3.5) --------------------------------------------------


def validate_entry_name(name: str) -> str:
    """Return ``name`` when it is a safe entry stem, else raise.

    A stem is 1 to 96 UTF-8 bytes of ``[a-z0-9._-]``, never starting or
    ending with a dot, never containing ``..``, not a reserved name (with or
    without ``.md``), and not a Windows device name: the part before the
    first dot may not be ``con``, ``prn``, ``aux``, ``nul``, ``com0`` to
    ``com9`` or ``lpt0`` to ``lpt9``, so ``aux.x`` is refused as well. Text
    that cannot be encoded as UTF-8 (a lone surrogate) raises
    :class:`AgentPackNameError`.
    """
    if not isinstance(name, str) or not name:
        raise AgentPackNameError("entry name must be a non-empty string")
    try:
        size = len(name.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise AgentPackNameError("entry name is not encodable as UTF-8") from exc
    if size > AGENT_PACK_MAX_NAME_BYTES:
        raise AgentPackNameError(f"entry name exceeds {AGENT_PACK_MAX_NAME_BYTES} bytes")
    if not _NAME_PATTERN.fullmatch(name):
        raise AgentPackNameError("entry name has characters outside [a-z0-9._-]")
    if name.startswith(".") or name.endswith(".") or ".." in name:
        raise AgentPackNameError("entry name has a leading, trailing or doubled dot")
    lowered = name.lower()
    if lowered.split(".", 1)[0] in _DEVICE_NAMES:
        raise AgentPackNameError("entry name is a device name")
    if lowered in _RESERVED_STEMS or f"{lowered}.md" in _RESERVED_STEMS:
        raise AgentPackNameError("entry name is reserved")
    return name


def slug_to_entry_name(slug: str) -> str:
    """Map a slug to a safe stem: ``/`` becomes ``__``, then validate."""
    if not isinstance(slug, str) or not slug:
        raise AgentPackNameError("slug must be a non-empty string")
    return validate_entry_name(slug.replace("/", "__"))


def fallback_name(slug: str, window: int = 0) -> str:
    """Return ``e`` plus 16 hex characters of the slug's SHA-256, by window."""
    if isinstance(window, bool) or not isinstance(window, int) or not 0 <= window < _FALLBACK_WINDOWS:
        raise AgentPackCollisionError("fallback window is out of range", reason=REASON_NAME_COLLISION)
    digest = hashlib.sha256(_utf8(slug)).hexdigest()
    return validate_entry_name("e" + digest[window * 16 : window * 16 + 16])


def entry_path(stem: str) -> str:
    """Return the pack-relative path ``entries/<stem>.md`` for a safe stem."""
    return f"{ENTRIES_DIR}/{validate_entry_name(stem)}.md"


def parse_entry_path(path: Any) -> str:
    """Return the stem of ``entries/<stem>.md`` or raise on any other layout.

    Exactly one level deep: no ``/`` or backslash inside the stem, no
    leading ``/``, no NUL, no ``..``, and the stem must pass
    :func:`validate_entry_name`.
    """
    if not isinstance(path, str):
        raise AgentPackNameError("entry path must be a string")
    if "\x00" in path or "\\" in path or path.startswith("/"):
        raise AgentPackNameError("entry path has a forbidden character")
    prefix = ENTRIES_DIR + "/"
    if not path.startswith(prefix) or not path.endswith(".md"):
        raise AgentPackNameError("entry path must be entries/<name>.md")
    stem = path[len(prefix) : -len(".md")]
    if "/" in stem:
        raise AgentPackNameError("entry path must be one level deep")
    return validate_entry_name(stem)


def resolve_entry_names(slugs: Sequence[str]) -> dict[str, str]:
    """Assign every slug a unique safe stem, deterministically.

    ``slugs`` must be unique. Slugs are taken in canonical byte order. Pass
    one gives each slug whose derived name is valid and not yet taken that
    name. Pass two gives every other slug the digest fallback, advancing
    through the digest windows on a clash, and raises
    :class:`AgentPackCollisionError` (``name_collision``) when the windows
    run out. Nothing is ever overwritten.
    """
    if not isinstance(slugs, (list, tuple)) or not all(isinstance(x, str) for x in slugs):
        raise AgentPackArgumentError("slugs must be a list or tuple of strings")
    ordered = _sorted_text(list(slugs))
    if len(set(ordered)) != len(ordered):
        raise AgentPackArgumentError("slugs must be unique")
    names: dict[str, str] = {}
    taken: set[str] = set()
    pending: list[str] = []
    for slug in ordered:
        try:
            stem = slug_to_entry_name(slug)
        except AgentPackNameError:
            pending.append(slug)
            continue
        if stem in taken:
            pending.append(slug)
            continue
        names[slug] = stem
        taken.add(stem)
    for slug in pending:
        for window in range(_FALLBACK_WINDOWS):
            stem = fallback_name(slug, window)
            if stem not in taken:
                names[slug] = stem
                taken.add(stem)
                break
        else:
            raise AgentPackCollisionError(
                "no unused file name could be derived for a slug", reason=REASON_NAME_COLLISION
            )
    return names


# -- Text hygiene: newlines, redaction, Markdown (sections 3.2, 3.8) -----------

_LINE_BREAKS = re.compile("\r\n|[\r\x0b\x0c\x85\u2028\u2029]")
#: Control characters are removed (U+007F and the C1 range included; U+0085
#: is a line break and handled before this runs). Tab and LF are kept.
_CONTROL = re.compile("[\x00-\x08\x0e-\x1f\x7f-\x9f]")
#: Bidirectional controls, zero-width characters, soft hyphen, fillers and
#: tag characters: removed, so they can neither reorder displayed text nor
#: split a keyword the masks look for.
_INVISIBLE = re.compile(
    "[\u00ad\u034f\u061c\u115f\u1160\u180b-\u180e\u200b-\u200f\u202a-\u202e\u2060-\u206f\u3164\ufeff\uffa0\U000e0000-\U000e007f]"
)
_SURROGATES = re.compile("[\ud800-\udfff]")
_ORDERED_ITEM = re.compile(r"(\d{1,9})([.)])(?=\s|\Z)")
_BULLET_ITEM = re.compile(r"[-+*](?=\s|\Z)")
_BREAK_LINE = re.compile(r"(?:(?:[-*_][ \t]*){3,}|-+[ \t]*|=+[ \t]*)")
_FENCE = re.compile(r"(?:`{3,}|~{3,})")
_BRACKET_OPEN = re.compile(r"\[(?!REDACTED\])")

# Supplementary credential masking (see the module docstring for limits).
#
# Every pattern here is linear in the input: no nested or overlapping
# unbounded quantifiers, a bounded scheme prefix, and the key/value scan is a
# single left-to-right pass that never revisits a character. The key run that
# follows a keyword is consumed once per run, and a quote with no closing
# partner is looked for once, not once per keyword.
_CRED_WORDS = (
    r"(?:password|passwd|pwd|secret|token|api[_\-]?key|apikey|authorization|credential|private[_\-]?key"
    r"|access[_\-]?key|connection[_\-]?string|dsn|jwt)"
)
#: Punctuation that may sit between the letters of a keyword (``pass.word``,
#: ``to/ken``, ``api_key``) in a keyword scan. Used for keywords only, never
#: for values, so nothing else in the text is rewritten.
_KEYWORD_GAP = r"[._\-/:]*"
_KEYWORDS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "authorization",
    "credential",
    "privatekey",
    "accesskey",
    "connectionstring",
    "dsn",
    "jwt",
)
_CRED_WORD = re.compile("(?:" + "|".join(_KEYWORD_GAP.join(word) for word in _KEYWORDS) + ")", re.IGNORECASE)
_VALUE_GAP = re.compile(r"(?:\s|%20|%09|=|:|%3[da])*", re.IGNORECASE)
#: Credential keywords and token prefixes the shared helper keys on. Each one
#: in a field counts extra work units (see ``AGENT_PACK_WORK_PER_ANCHOR``).
_COST_ANCHOR = re.compile(
    r"pass|secret|token|api[_ -]?key|access[_ -]?key|private[_ -]?key|bearer|credential|login|"
    r"glpat-|eyJ|gh[pousr]_|github_pat_|xox[abprs]-|AKIA|ASIA|AIza|sk-|[prs]k_(?:live|test)_",
    re.IGNORECASE,
)
_COST_WORD = re.compile(r"\w+")
_KEY_RUN = re.compile(r"[a-z0-9_.\-]*", re.IGNORECASE)
_WHITESPACE = re.compile(r"\s*")
_SEPARATOR = re.compile(r"=|:|%3[da]", re.IGNORECASE)
_BARE_VALUE = re.compile(r"[^\s\"',&;}\]]+")
_URL_USERINFO = re.compile(r"([a-z][a-z0-9+.\-]{0,31}://[^\s/:@]*:)[^\s/@]+(@)", re.IGNORECASE)
_AUTH_HEADER = re.compile(r"(authorization\s*(?:=|:|%3[da])\s*)(?:(?:bearer|basic|token)\s+)?[^\s\"']+", re.IGNORECASE)
_BEARER = re.compile(r"(\bbearer\s+)([A-Za-z0-9._~+/=\-]{8,})", re.IGNORECASE)
_BEARER_NON_LETTER = re.compile(r"[0-9._~+/=\-]")
_MASKED = "[REDACTED]"

#: Structured-value keys: the key is folded (compatibility form, look-alike
#: letters, invisible characters, separators removed) before this check.
_CRED_KEY_WORDS = (
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "authorization",
    "auth",
    "bearer",
    "jwt",
    "credential",
    "privatekey",
    "accesskey",
    "session",
    "cookie",
    "dsn",
    "connectionstring",
)
_CRED_KEY = re.compile("|".join(_CRED_KEY_WORDS))
#: Characters dropped from a detection copy: emphasis and code markers,
#: backslash escapes, and the ``-`` and ``_`` that can split a keyword.
_DETECT_STRIP = re.compile(r"[*`\\_\-]")
#: Common look-alike letters (Cyrillic and Greek) folded to Latin for
#: detection. Compatibility forms such as fullwidth letters are handled by
#: NFKC; look-alikes with no NFKC mapping need this table, which is not
#: exhaustive (see the module docstring).
_CONFUSABLES = str.maketrans(
    {
        **{ord(a): b for a, b in zip("аеорсхуіѕјԁктԝһ", "aeopcxyisjdktwh")},
        **{ord(a): b for a, b in zip("АВЕКМНОРСТХІЅЈ", "ABEKMHOPCTXISJ")},
        **{ord(a): b for a, b in zip("αορτκνυιε", "aoptkvuie")},
        **{ord(a): b for a, b in zip("ΑΒΕΙΚΜΝΟΡΤΧΥΖ", "ABEIKMNOPTXYZ")},
        0x0131: "i",
        0x0261: "g",
    }
)
_SLUG_CRED_SHAPE = re.compile(
    r"(?:\A|[/_.\-])(?:" + _CRED_WORDS + r"|bearer|auth|session|cookie)[/_.\-]+([a-z0-9]{8,})",
    re.IGNORECASE,
)
_SLUG_JWT_SHAPE = re.compile(r"eyj[a-z0-9_\-]{8,}\.[a-z0-9_\-]{8,}", re.IGNORECASE)

_MAX_STRUCT_DEPTH = 16

_LOG = logging.getLogger(__name__)

#: Bound on integers rendered into an entry (claim index, source version).
_MAX_RENDERED_INT = 2**63 - 1

#: Remaining masking input for the record being built; ``None`` outside
#: :func:`assemble_pack`.
_RECORD_BUDGET: ContextVar[list[int] | None] = ContextVar("agent_pack_record_budget", default=None)
#: Remaining masking work units for the whole export; ``None`` outside
#: :func:`assemble_pack`.
_WORK_BUDGET: ContextVar[list[int] | None] = ContextVar("agent_pack_work_budget", default=None)


class _FieldTooLarge(_RecordUnreadable):
    """Internal: a text field (or a record's fields together) is over its bound."""

    reason = REASON_FIELD_TOO_LARGE


class _BudgetExhausted(AgentPackError):
    """Internal: the export's masking work budget is spent."""

    reason = REASON_BUDGET_EXHAUSTED


class _RecordTooCostly(_RecordUnreadable):
    """Internal: one record would spend more than its share of the work budget."""

    reason = REASON_RECORD_TOO_COSTLY


#: Work units the record being built may still spend; ``None`` outside
#: :func:`assemble_pack`.
_RECORD_WORK: ContextVar[list[int] | None] = ContextVar("agent_pack_record_work", default=None)


def _work_units(text: str, size: int) -> int:
    """Work units for masking ``text``: bytes, plus a weight per word and per anchor.

    Anchors and words are counted on the text as written and on its detection
    form (character references decoded, NFKC, look-alikes folded), because the
    masking passes run on both and an anchor can hide behind an entity.
    """
    forms = [text]
    if "&" in text or not text.isascii():
        forms.append(_detect_form(text))
    anchors = max(sum(1 for _ in _COST_ANCHOR.finditer(form)) for form in forms)
    words = max(sum(1 for _ in _COST_WORD.finditer(form)) for form in forms)
    return size + AGENT_PACK_WORK_PER_ANCHOR * anchors + AGENT_PACK_WORK_PER_WORD * words


def _charge(text: str) -> None:
    """Refuse text over the per-field bound, and count it against the budgets.

    The record budget counts bytes. The export budget counts work units (see
    :func:`_work_units`), and one record may spend only a fixed share of it.
    Charging happens before any masking, so refused text costs nothing.
    """
    size = len(text.encode("utf-8", errors="surrogatepass"))
    if size > AGENT_PACK_MAX_FIELD_BYTES:
        raise _FieldTooLarge("a text field is over the per-field bound")
    budget = _RECORD_BUDGET.get()
    if budget is not None:
        budget[0] -= size
        if budget[0] < 0:
            raise _FieldTooLarge("the record's text is over the per-record bound")
    work = _WORK_BUDGET.get()
    if work is not None:
        units = _work_units(text, size)
        if units > work[0]:
            raise _BudgetExhausted("the export's masking work budget is spent")
        share = _RECORD_WORK.get()
        if share is not None:
            if units > share[0]:
                raise _RecordTooCostly("the record would spend more than its share of the work budget")
            share[0] -= units
        work[0] -= units


def _text_size(value: Any, depth: int = 0) -> int:
    """Cheap total of the text bytes in a stored value, before any masking."""
    if depth > _MAX_STRUCT_DEPTH + 4:
        raise _RecordUnreadable("record is nested too deeply")
    if isinstance(value, str):
        return len(value.encode("utf-8", errors="surrogatepass"))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return len(value)
    if isinstance(value, Mapping):
        return sum(_text_size(k, depth + 1) + _text_size(v, depth + 1) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return sum(_text_size(v, depth + 1) for v in value)
    return 0


def _normalize_text(text: str) -> str:
    """LF line endings; surrogates, bidi, zero-width and control characters removed."""
    text = _SURROGATES.sub("�", text)
    text = _INVISIBLE.sub("", text)
    text = _LINE_BREAKS.sub("\n", text)
    text = _CONTROL.sub("", text)
    return "\n".join(line.rstrip() for line in text.split("\n"))


def _fold(text: str) -> str:
    """Detection copy: character references decoded, NFKC, look-alikes folded."""
    try:
        decoded = html.unescape(text)
    except (ValueError, OverflowError) as exc:
        raise _RecordUnreadable("text has an unreadable character reference") from exc
    folded = unicodedata.normalize("NFKC", decoded).translate(_CONFUSABLES)
    folded = _INVISIBLE.sub("", _SURROGATES.sub("�", folded))
    return _CONTROL.sub("", folded)


def _detect_form(text: str) -> str:
    """Detection copy of ``text``: folded, with markup and split characters removed."""
    form = _DETECT_STRIP.sub("", _fold(text))
    if len(form) > AGENT_PACK_MAX_FIELD_BYTES:
        raise _FieldTooLarge("text grows past the per-field bound when normalized")
    return form


def _key_form(key: str) -> str:
    """Folded, case-insensitive form of a key with every separator removed."""
    folded = _DETECT_STRIP.sub("", _fold(key)).casefold()
    return "".join(ch for ch in folded if not ch.isspace() and ch != ".")


def _credential_key(key: str) -> bool:
    """True when a structured-value key names a credential."""
    return _CRED_KEY.search(_key_form(key)) is not None


def _value_end(text: str, start: int) -> int | None:
    """End of the value that begins at ``start``, or ``None`` when there is none.

    A quoted value ends at its closing quote. A quote with no closing partner
    masks to the end of the line (fail closed). The closing quote is searched
    for once per value: a search that fails means no later quote of that kind
    exists, so no later keyword can start such a value and the search is
    never repeated.
    """
    size = len(text)
    if start >= size:
        return None
    if text.startswith(_MASKED, start):
        return start + len(_MASKED)
    char = text[start]
    quote_at = start
    if char == "\\" and text.startswith('"', start + 1):
        quote_at = start + 1
        char = '"'
    if char in "\"'":
        close = text.find(char, quote_at + 1)
        if close < 0:
            eol = text.find("\n", quote_at + 1)
            return size if eol < 0 else eol
        return close + 1
    bare = _BARE_VALUE.match(text, start)
    return bare.end() if bare else None


def _mask_key_values(text: str) -> str:
    """Mask the value after each credential keyword and its ``=`` or ``:``.

    One left-to-right pass: after a keyword that does not lead to a
    separator, the scan resumes after the keyword's whole key run, because
    every later keyword in that run would fail the same way.
    """
    size = len(text)
    out: list[str] = []
    copied = 0
    pos = 0
    while True:
        word = _CRED_WORD.search(text, pos)
        if word is None:
            break
        run_end = _KEY_RUN.match(text, word.end()).end()  # type: ignore[union-attr]
        at = run_end
        if at < size and text[at] == "\\":
            at += 1
        if at < size and text[at] in "\"'":
            at += 1
        at = _WHITESPACE.match(text, at).end()  # type: ignore[union-attr]
        sep = _SEPARATOR.match(text, at)
        if sep is None:
            pos = run_end
            continue
        value_start = _VALUE_GAP.match(text, sep.end()).end()  # type: ignore[union-attr]
        value_end = _value_end(text, value_start)
        if value_end is None:
            pos = sep.end()
            continue
        out.append(text[copied:value_start])
        out.append(_MASKED)
        copied = pos = value_end
    if not out:
        return text
    out.append(text[copied:])
    return "".join(out)


def _mask_bearer(match: re.Match[str]) -> str:
    if _BEARER_NON_LETTER.search(match.group(2)) is None:
        return match.group(0)
    return match.group(1) + _MASKED


def _mask(text: str) -> str:
    """Supplementary credential masking over normalized text."""
    text = _URL_USERINFO.sub(r"\1[REDACTED]\2", text)
    text = _AUTH_HEADER.sub(r"\1[REDACTED]", text)
    text = _BEARER.sub(_mask_bearer, text)
    return _mask_key_values(text)


def _mask_obfuscated(masked: str) -> str:
    """Catch keywords hidden by markup, escapes, entities or look-alikes.

    Masks a detection copy of the text. When that finds nothing the text is
    returned unchanged; when it finds a credential the whole field is
    returned in its detection form with the value masked, so no span of the
    original has to be mapped back.
    """
    form = _detect_form(masked)
    if form == masked:
        return masked
    remasked = _mask(form)
    return remasked if remasked != form else masked


_WORD_RUN = re.compile(r"[\w.\-]+")


def _shared_redact(text: str) -> str:
    """Run the shared helper, after refusing text it handles in quadratic time.

    The shared helper slows quadratically on one long unbroken run of word
    characters that holds credential keywords (measured: tens of seconds for
    a 64 KiB run, with ``-`` and ``.`` joins included). Real values are far
    shorter than the bound, so a longer run makes the record unreadable.
    """
    if max(map(len, _WORD_RUN.findall(text)), default=0) > AGENT_PACK_MAX_WORD_RUN:
        raise _FieldTooLarge("text has a run of word characters over the bound")
    return redact_content(text)


def _redacted(text: str) -> str:
    """Bound, normalize, apply the supplementary masks, then the shared helper."""
    _charge(text)
    return _shared_redact(_mask_obfuscated(_mask(_normalize_text(text))))


def _slug_flagged(slug: str) -> bool:
    """True when a canonical slug looks like a credential.

    Checks the slug, its upper-case form (the shared shapes are case
    sensitive), its detection form, the keyword-then-value shape
    (``password-<value>``, ``secret/<value>``) and a lowercased token shape.
    A slug is at most 200 characters, so every check here is bounded.
    """
    for form in {slug, slug.upper(), _detect_form(slug)}:
        if redact_content(form) != form or _mask(form) != form:
            return True
    for match in _SLUG_CRED_SHAPE.finditer(slug):
        if any(ch.isdigit() for ch in match.group(1)):
            return True
    return _SLUG_JWT_SHAPE.search(slug) is not None


def _escape_inline(line: str) -> str:
    """Neutralize inline syntax that could open HTML, comments, links or images."""
    line = line.replace("\\", "\\\\").replace("<", "\\<")
    line = _BRACKET_OPEN.sub(r"\\[", line)
    return line.replace("](", "]\\(")


def _neutralize_line(line: str) -> str:
    """Backslash-escape the first character that would start Markdown structure.

    A line indented four columns or more (a tab counts as four) is re-indented
    to two spaces first, so it can never open an indented code block.
    """
    body = line.lstrip(" \t")
    indent = line[: len(line) - len(body)]
    if not body:
        return line
    if len(indent.expandtabs(4)) >= 4:
        # Four columns of indent would open a code block (a ``<pre>``): keep
        # the text, drop the indent.
        indent = "  "
        line = indent + body
    if body[0] in "#>":
        return indent + "\\" + body
    if _FENCE.match(body) or _BREAK_LINE.fullmatch(body):
        return indent + "\\" + body
    if _BULLET_ITEM.match(body):
        return indent + "\\" + body
    ordered = _ORDERED_ITEM.match(body)
    if ordered:
        end = ordered.end(1)
        return indent + body[:end] + "\\" + body[end:]
    return line


def _collapse(text: str) -> str:
    return " ".join(part.strip() for part in text.split("\n") if part.strip())


def escape_markdown_block(text: str) -> str:
    """Neutralize Markdown structure in free text that sits on its own lines.

    Line endings are normalized to LF, bidirectional and control characters
    are removed and trailing whitespace is stripped. Backslashes, ``<`` (raw
    HTML and comments), ``[`` (links and images, except the ``[REDACTED]``
    marker) and ``](`` / ``][`` are escaped, and every line that could open a
    heading, blockquote, fence (backtick or tilde), list item, ordered item,
    thematic break, setext underline, or reference definition has that marker
    backslash-escaped. The result is the same for ``\\n``, ``\\r\\n`` and
    ``\\r`` spellings of the same text. It is not idempotent: apply it once.
    """
    if not isinstance(text, str):
        raise AgentPackArgumentError("text must be a string")
    normalized = _normalize_text(text)
    return "\n".join(_neutralize_line(_escape_inline(line)) for line in normalized.split("\n")).strip("\n")


def escape_markdown_line(text: str) -> str:
    """Collapse free text to one escaped line for use after a fixed prefix.

    Same escaping as :func:`escape_markdown_block`, applied once.
    """
    if not isinstance(text, str):
        raise AgentPackArgumentError("text must be a string")
    return _neutralize_line(_escape_inline(_collapse(_normalize_text(text))))


def _text(value: Any, field: str) -> str | None:
    """Return a stored text column as ``str``, or ``None`` when absent."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _RecordUnreadable(f"{field} is not valid UTF-8") from exc
    raise _RecordUnreadable(f"{field} is not text")


def _block(value: Any, field: str) -> str | None:
    text = _text(value, field)
    if text is None or not text.strip():
        return None
    return escape_markdown_block(_redacted(text.strip()))


def _line(value: Any, field: str) -> str | None:
    text = _text(value, field)
    if text is None or not text.strip():
        return None
    return escape_markdown_line(_redacted(text))


def _plain_line(value: Any, field: str) -> str | None:
    """Masked, collapsed single line without Markdown escaping (for JSON)."""
    text = _text(value, field)
    if text is None or not text.strip():
        return None
    return _collapse(_redacted(text)) or None


def _mask_structure(value: Any, depth: int = 0) -> Any:
    """Mask every string leaf, and every value under a credential-like key."""
    if depth > _MAX_STRUCT_DEPTH:
        raise _RecordUnreadable("structured value is nested too deeply")
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return _redacted(value)
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise _RecordUnreadable("structured value has a non-text key")
            masked_key = _redacted(key)
            if masked_key in out:
                raise _RecordUnreadable("structured value has colliding keys")
            out[masked_key] = _MASKED if _credential_key(key) else _mask_structure(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        items = [_mask_structure(v, depth + 1) for v in value]
        if items and all(isinstance(v, str) for v in items):
            items = _sorted_text(items)
        return items
    raise _RecordUnreadable("structured value has an unsupported type")


def _canonical_value(value: Any, field: str) -> str:
    """Render a stored JSON-shaped value as masked canonical JSON text.

    Strings are masked before serialization, so escaped quotes in the
    JSON text cannot defeat the maskers.
    """
    try:
        text = canonical_json(_mask_structure(value))
    except AgentPackArgumentError as exc:
        raise _RecordUnreadable(f"{field} is not canonical-JSON safe") from exc
    return _code_span(_collapse(_normalize_text(text)))


def _code_span(text: str) -> str:
    """Wrap one line of text in an inline code span that its own content cannot close."""
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    fence = "`" * (longest + 1)
    pad = " " if text.startswith(("`", " ")) or text.endswith(("`", " ")) else ""
    return f"{fence}{pad}{text}{pad}{fence}"


# -- Entry rendering (sections 3.1, 3.4, 3.8) ----------------------------------


def _title(row: Mapping[str, Any]) -> str:
    slug = _slug_of(row)
    return _line(row.get("subject"), "subject") or _line(slug, "slug") or slug


def _plain(value: str) -> str:
    """An exact ``str`` copy of ``value``, so a ``str`` subclass cannot travel on."""
    return str.__getitem__(value, slice(None))


def _slug_of(row: Mapping[str, Any]) -> str:
    slug = row.get("slug")
    try:
        if not isinstance(slug, str):
            raise ValueError
        slug = _plain(slug)
        if normalize_slug(slug) != slug:
            raise ValueError
    except ValueError as exc:
        raise _RecordUnreadable("slug is not a canonical slug") from exc
    return slug


def _join(lines: list[str]) -> str:
    """Join lines into a file: LF, no trailing space, one trailing newline."""
    return "\n".join(line.rstrip() for line in lines).rstrip("\n") + "\n"


def _render_entry(
    row: Mapping[str, Any],
    claims: Sequence[Mapping[str, Any]] | None,
    sources: Sequence[Mapping[str, Any]] | None,
    tier: int,
) -> str:
    slug = _slug_of(row)
    lines = [f"# {_title(row)}", "", f"Slug: {_line(slug, 'slug')}"]
    if tier >= 1:
        gist = _block(row.get("gist"), "gist")
        if gist:
            lines += ["", "## Gist", "", gist]
    if tier >= 2:
        body = _block(row.get("body"), "body")
        if body:
            lines += ["", "## Body", "", body]
        entities = row.get("entities")
        if entities is None:
            entities = ()
        if not isinstance(entities, (list, tuple)):
            raise _RecordUnreadable("entities is not a list")
        rendered = _sorted_text([e for e in (_line(x, "entity") for x in entities) if e])
        if rendered:
            lines += ["", "## Entities", ""] + [f"- {e}" for e in rendered]
        lines += ["", "## Validity", ""]
        lines.append(f"- Valid from: {_instant(row.get('valid_from'), 'valid_from') or 'none'}")
        lines.append(f"- Valid until: {_instant(row.get('valid_until'), 'valid_until') or 'none'}")
        lines.append(f"- Confidence: {_decimal(row.get('confidence'), 'confidence') or 'none'}")
        if not isinstance(claims, (list, tuple)) or not isinstance(sources, (list, tuple)):
            raise _RecordUnreadable("tier 2 needs claims and provenance rows as lists")
        lines += _render_claims(claims)
        lines += _render_provenance(row, sources)
    return _join(lines)


def _instant(value: Any, field: str) -> str | None:
    try:
        return normalize_instant(value)
    except AgentPackArgumentError as exc:
        raise _RecordUnreadable(f"{field} is not an instant") from exc


def _decimal(value: Any, field: str) -> str | None:
    try:
        return normalize_decimal(value)
    except AgentPackArgumentError as exc:
        raise _RecordUnreadable(f"{field} is not a finite number") from exc


def _claim_index(claim: Mapping[str, Any]) -> int:
    index = claim.get("claim_index")
    if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index <= _MAX_RENDERED_INT:
        raise _RecordUnreadable("claim_index is not a bounded non-negative integer")
    return index


def _id_list(value: Any, field: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise _RecordUnreadable(f"{field} is not a list")
    out = [_line(v, field) for v in value]
    if any(v is None for v in out):
        raise _RecordUnreadable(f"{field} has an empty id")
    return _sorted_text([v for v in out if v])


def _render_claims(claims: Sequence[Mapping[str, Any]]) -> list[str]:
    parsed: list[tuple[int, str, Mapping[str, Any]]] = []
    for claim in claims:
        if not isinstance(claim, Mapping):
            raise _RecordUnreadable("claim row is not a mapping")
        text = _block(claim.get("claim_text"), "claim_text")
        if text is None:
            raise _RecordUnreadable("claim has no text")
        parsed.append((_claim_index(claim), text, claim))
    if not parsed:
        return []
    parsed.sort(key=lambda item: (item[0], _utf8_key(item[1])))
    lines = ["", "## Claims"]
    for index, text, claim in parsed:
        lines += ["", f"### Claim {index}", "", text, ""]
        ids = _id_list(claim.get("source_memory_ids"), "source_memory_ids")
        lines.append(f"- Sources: {', '.join(ids) if ids else 'none'}")
        quote = _block(claim.get("quote"), "quote")
        if quote:
            lines.append("- Quote:")
            lines += [("> " + q).rstrip() for q in quote.split("\n")]
        if claim.get("source_span") is not None:
            lines.append(f"- Quote span: {_canonical_value(claim.get('source_span'), 'source_span')}")
        quote_hash = _line(claim.get("quote_hash"), "quote_hash")
        if quote_hash:
            lines.append(f"- Quote hash: {quote_hash}")
        if claim.get("source_hashes") is not None:
            lines.append(f"- Source hashes: {_canonical_value(claim.get('source_hashes'), 'source_hashes')}")
    return lines


def _render_provenance(row: Mapping[str, Any], sources: Sequence[Mapping[str, Any]]) -> list[str]:
    lines = ["", "## Provenance", ""]
    lines.append(f"- Compiler version: {_line(row.get('compiler_version'), 'compiler_version') or 'unknown'}")
    lines.append(f"- Compiled at: {_instant(row.get('compiled_at'), 'compiled_at') or 'unknown'}")
    rendered: list[tuple[bytes, str]] = []
    for source in sources:
        if not isinstance(source, Mapping):
            raise _RecordUnreadable("provenance row is not a mapping")
        sid = _line(source.get("source_memory_id"), "source_memory_id")
        if sid is None:
            raise _RecordUnreadable("provenance row has no source id")
        version = source.get("source_version")
        if version is not None and (
            isinstance(version, bool)
            or not isinstance(version, int)
            or not -_MAX_RENDERED_INT <= version <= _MAX_RENDERED_INT
        ):
            raise _RecordUnreadable("source_version is not a bounded integer")
        chash = _line(source.get("content_hash"), "content_hash")
        text = f"- Source {sid} version {version if version is not None else 'unknown'} hash {chash or 'unknown'}"
        rendered.append((_utf8_key(text), text))
    rendered.sort()
    if rendered:
        lines += ["", "Sources:", ""] + [t for _, t in rendered]
    return lines


def _render_index_md(rows: Sequence["EntryRow"], tier: int, gists: Mapping[str, str]) -> str:
    """Render ``INDEX.md``; ``gists`` holds already redacted one-line gists."""
    lines = ["# Agent Pack Index"]
    for item in rows:
        title = escape_markdown_line(item.subject) if item.subject else item.slug
        lines += ["", f"## {title}", "", f"- Slug: {item.slug}", f"- Path: {item.path}"]
        if tier >= 1 and gists.get(item.slug):
            lines.append(f"- Gist: {escape_markdown_line(gists[item.slug])}")
    return _join(lines)


# -- Frozen results and the manifest (section 3.7) -----------------------------


@dataclass(frozen=True)
class EntryRow:
    """One row of the manifest entry table."""

    path: str
    slug: str
    sha256: str
    content_hash: str
    revision: int
    state: str
    subject: str | None

    def __post_init__(self) -> None:
        parse_entry_path(self.path)
        if not isinstance(self.slug, str) or normalize_slug(self.slug) != self.slug:
            raise AgentPackArgumentError("entry slug is not a canonical slug")
        if not isinstance(self.sha256, str) or not _HEX64.fullmatch(self.sha256):
            raise AgentPackArgumentError("entry sha256 must be 64 lowercase hex characters")
        if not isinstance(self.content_hash, str) or not _HEX64.fullmatch(self.content_hash):
            raise AgentPackArgumentError("entry content_hash must be 64 lowercase hex characters")
        if isinstance(self.revision, bool) or not isinstance(self.revision, int):
            raise AgentPackArgumentError("entry revision must be an integer")
        if not isinstance(self.state, str) or not self.state:
            raise AgentPackArgumentError("entry state must be non-empty text")
        if self.subject is not None and not isinstance(self.subject, str):
            raise AgentPackArgumentError("entry subject must be text or None")

    def to_dict(self) -> dict[str, Any]:
        return {
            "content_hash": self.content_hash,
            "path": self.path,
            "revision": self.revision,
            "sha256": self.sha256,
            "slug": self.slug,
            "state": self.state,
            "subject": self.subject,
        }


@dataclass(frozen=True)
class Manifest:
    """The pack manifest. Immutable; ``to_dict`` returns a fresh copy."""

    format: str
    namespace: str
    tier: int
    state_filter: str | None
    window_limit: int | None
    producer_version: str
    entries: tuple[EntryRow, ...]
    pack_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "counts": {"entries": len(self.entries)},
            "entries": [row.to_dict() for row in self.entries],
            "format": self.format,
            "namespace": self.namespace,
            "options": {"limit": self.window_limit, "state": self.state_filter},
            "pack_digest": self.pack_digest,
            "producer": {"name": "mnemos", "version": self.producer_version},
            "tier": self.tier,
        }


@dataclass(frozen=True)
class PackEntryFile:
    """One entry file: its pack-relative path and exact text."""

    path: str
    content: str


@dataclass(frozen=True)
class PackResult:
    """The assembled pack and its accounting."""

    manifest: Manifest
    manifest_json: str
    index_md: str
    entries: tuple[PackEntryFile, ...]
    skipped: tuple[tuple[str, int], ...]
    truncated: bool
    total_bytes: int
    #: Exception class names (never messages or values) behind the records
    #: skipped as unreadable, with counts, for diagnosing swallowed errors.
    unreadable_detail: tuple[tuple[str, int], ...] = ()

    def files(self) -> dict[str, str]:
        """Return a fresh ``path -> text`` mapping of every file in the pack."""
        out = {"manifest.json": self.manifest_json, "INDEX.md": self.index_md}
        out.update({f.path: f.content for f in self.entries})
        return out


@dataclass(frozen=True)
class VerifyResult:
    """Offline verify outcome: ``ok`` and the sorted drift codes."""

    ok: bool
    drift_codes: tuple[str, ...]


@dataclass(frozen=True)
class PackRecordInput:
    """One record as the caller read it.

    ``claims`` and ``sources`` are ``None`` when the caller did not read
    them (tiers 0 and 1). A tier-2 record without them is skipped as
    unreadable, never rendered with empty citations.
    """

    row: Mapping[str, Any]
    claims: Sequence[Mapping[str, Any]] | None = None
    sources: Sequence[Mapping[str, Any]] | None = None


def build_manifest(
    *,
    namespace: str,
    tier: int,
    entries: Sequence[EntryRow | Mapping[str, Any]],
    state_filter: str | None = None,
    window_limit: int | None = None,
    producer_version: str | None = None,
) -> Manifest:
    """Build an immutable manifest; entries are copied, never aliased.

    ``entries`` must already be in canonical slug order. The pack digest is
    computed here over the canonical JSON of the manifest without it.
    """
    if not isinstance(namespace, str) or not namespace:
        raise AgentPackArgumentError("namespace must be a non-empty string")
    if any(unicodedata.category(ch) in ("Cc", "Zl", "Zp", "Cs") for ch in namespace):
        raise AgentPackArgumentError("namespace must not contain control characters or line breaks")
    _check_tier(tier)
    if not isinstance(entries, (list, tuple)):
        raise AgentPackArgumentError("entries must be a list or tuple")
    if producer_version is not None and not isinstance(producer_version, str):
        raise AgentPackArgumentError("producer_version must be text")
    rows: list[EntryRow] = []
    for item in entries:
        if isinstance(item, EntryRow):
            rows.append(EntryRow(**item.to_dict()))
        elif isinstance(item, Mapping):
            missing = [k for k in EntryRow.__dataclass_fields__ if k not in item]
            if missing:
                raise AgentPackArgumentError(f"entry is missing fields: {sorted(missing)}")
            rows.append(EntryRow(**{k: item[k] for k in EntryRow.__dataclass_fields__}))
        else:
            raise AgentPackArgumentError("entry must be an EntryRow or a mapping")
    slugs = [r.slug for r in rows]
    if slugs != _sorted_text(slugs) or len(set(slugs)) != len(slugs):
        raise AgentPackArgumentError("entries must be unique and in canonical slug order")
    draft = Manifest(
        format=AGENT_PACK_FORMAT,
        namespace=namespace,
        tier=tier,
        state_filter=state_filter,
        window_limit=window_limit,
        producer_version=producer_version if producer_version is not None else _PRODUCER_VERSION,
        entries=tuple(rows),
        pack_digest="",
    )
    return replace(draft, pack_digest=compute_pack_digest(draft.to_dict()))


# -- Gates (section 3.3) -------------------------------------------------------


def _gate_vault_namespace(row: Mapping[str, Any], namespace: str) -> str | None:
    if namespace.lower() == VAULT_NAMESPACE:
        return REASON_VAULT_NAMESPACE
    row_ns = row.get("namespace")
    if not isinstance(row_ns, str):
        return REASON_RECORD_UNREADABLE
    if row_ns.strip().lower() == VAULT_NAMESPACE:
        return REASON_VAULT_NAMESPACE
    if row_ns != namespace:
        return REASON_SCOPE_DENIED
    return None


def _gate_lifecycle(row: Mapping[str, Any], state_filter: str | None) -> str | None:
    state = row.get("state")
    if not isinstance(state, str):
        return REASON_UNSERVABLE_STATE
    if state.strip().lower() == "stale" or row.get("stale_at") is not None:
        return REASON_STALE
    if state not in SERVABLE_STATES:
        return REASON_UNSERVABLE_STATE
    if state_filter is not None and state != state_filter:
        return REASON_UNSERVABLE_STATE
    return None


def _gate_permission(row: Mapping[str, Any], user: UserContext) -> str | None:
    permission = row.get("permission")
    if permission is None:
        return None
    if not isinstance(permission, Mapping):
        return REASON_PERMISSION_UNREADABLE
    scope = permission.get("scope")
    if not isinstance(scope, str):
        return REASON_PERMISSION_UNREADABLE
    if scope in _NAMESPACE_SCOPES:
        return None
    if scope != "private":
        return REASON_PERMISSION_UNREADABLE
    principals = permission.get("principals")
    if not isinstance(principals, (list, tuple)) or not all(isinstance(p, str) for p in principals):
        return REASON_PERMISSION_UNREADABLE
    if user.role == "root":
        return None
    caller = user.user_id
    if not isinstance(caller, str) or not caller:
        return REASON_PERMISSION_DENIED
    if any(caller == p for p in principals):
        return None
    return REASON_PERMISSION_DENIED


def _gate_parent(row: Mapping[str, Any], namespace: str, state: str | None, user: UserContext) -> str | None:
    return _gate_vault_namespace(row, namespace) or _gate_lifecycle(row, state) or _gate_permission(row, user)


def _gate_sources(sources: Sequence[Mapping[str, Any]] | None) -> str | None:
    if sources is None:
        return None
    if not isinstance(sources, (list, tuple)):
        return REASON_RECORD_UNREADABLE
    for source in sources:
        if not isinstance(source, Mapping):
            return REASON_RECORD_UNREADABLE
        vault_state = source.get("vault_state")
        if vault_state is None:
            continue
        if not isinstance(vault_state, str) or vault_state.strip().lower() not in _OPEN_VAULT_STATES:
            return REASON_SOURCE_VAULTED
    return None


# -- Assembly ------------------------------------------------------------------


def _check_tier(tier: Any) -> int:
    if isinstance(tier, bool) or not isinstance(tier, int) or tier not in PACK_TIERS:
        raise AgentPackArgumentError(f"tier must be one of {list(PACK_TIERS)}")
    return tier


def _bounded(name: str, value: Any, default: int, hard_cap: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise AgentPackArgumentError(f"{name} must be an integer")
    if value < 1 or value > hard_cap:
        raise AgentPackArgumentError(f"{name} must be between 1 and {hard_cap}", measured=value)
    return value


def _resolve_limits(
    max_records: int | None, max_entry_bytes: int | None, max_total_bytes: int | None, max_work_bytes: int | None = None
) -> tuple[int, int, int, int]:
    try:
        cfg_records, cfg_entry, cfg_total = agent_pack_limits()
        cfg_work = agent_pack_work_limit()
    except ValidationError as exc:
        raise AgentPackArgumentError("an MNEMOS_AGENT_PACK_* limit is outside its allowed range") from exc
    return (
        _bounded("max_records", max_records, cfg_records, AGENT_PACK_MAX_RECORDS_HARD_CAP),
        _bounded("max_entry_bytes", max_entry_bytes, cfg_entry, AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP),
        _bounded("max_total_bytes", max_total_bytes, cfg_total, AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP),
        _bounded("max_work_bytes", max_work_bytes, cfg_work, AGENT_PACK_MAX_WORK_HARD_CAP),
    )


def _check_state_filter(state: Any) -> str | None:
    if state is None:
        return None
    if not isinstance(state, str) or state not in SERVABLE_STATES:
        raise AgentPackArgumentError(f"state must be one of {sorted(SERVABLE_STATES)}")
    return state


def _resolve_namespace(namespace: str | None, user: UserContext | None) -> str:
    if user is not None and not isinstance(user, UserContext):
        raise AgentPackArgumentError("user must be a UserContext or None")
    try:
        return resolve_read_scope(namespace, user)
    except PermissionError as exc:
        raise AgentPackScopeError(str(exc)) from exc
    except ValueError as exc:
        raise AgentPackArgumentError(str(exc)) from exc


@dataclass(frozen=True)
class _Built:
    slug: str
    content: str
    size: int
    sha256: str
    content_hash: str
    revision: int
    state: str
    subject: str | None
    gist: str


_CLASS_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")


def _safe_class_name(exc: BaseException) -> str:
    """The class name of ``exc`` when it is a plain, importable name, else ``Exception``.

    A foreign object may carry a class built at run time, with a name that
    holds data, or a ``__name__`` that raises. Only a name that matches a
    fixed pattern and resolves back to the same class (in builtins or its own
    module) is reported.
    """
    try:
        cls = type(exc)
        name = cls.__name__
        if not isinstance(name, str) or _CLASS_NAME.fullmatch(name) is None:
            return "Exception"
        module = cls.__module__
        if module == "builtins":
            owner: Any = builtins
        else:
            owner = sys.modules.get(module) if isinstance(module, str) else None
        return name if owner is not None and getattr(owner, name, None) is cls else "Exception"
    except Exception:
        return "Exception"


def _count_unreadable(exc: Exception, skipped: Counter[str], detail: Counter[str]) -> None:
    """Count a skipped record by reason and by exception class name (never the message)."""
    skipped[exc.reason if isinstance(exc, _RecordUnreadable) else REASON_RECORD_UNREADABLE] += 1
    name = _safe_class_name(exc)
    detail[name] += 1
    _LOG.debug("agent-pack record skipped: %s", name)


def _build_entry(slug: str, item: PackRecordInput, tier: int) -> _Built:
    """Render one record that passed the gates; raise when it cannot be rendered."""
    row = item.row
    if _text_size(row) + _text_size(item.claims) + _text_size(item.sources) > AGENT_PACK_MAX_RECORD_INPUT_BYTES:
        raise _FieldTooLarge("the record's text is over the per-record bound")
    content = _render_entry(row, item.claims, item.sources, tier)
    raw = content.encode("utf-8")
    chash = row.get("content_hash")
    revision = row.get("revision")
    if not isinstance(chash, str) or not _HEX64.fullmatch(chash):
        raise _RecordUnreadable("content_hash is not 64 lowercase hex characters")
    chash = _plain(chash)
    if isinstance(revision, bool) or not isinstance(revision, int) or abs(revision) > _MAX_RENDERED_INT:
        raise _RecordUnreadable("revision is not a bounded integer")
    subject = _plain_line(row.get("subject"), "subject")
    gist = (_plain_line(row.get("gist"), "gist") or "") if tier >= 1 else ""
    return _Built(
        slug=slug,
        content=content,
        size=len(raw),
        sha256=compute_entry_sha256(content),
        content_hash=chash,
        revision=revision,
        state=_plain(str(row.get("state"))),
        subject=subject,
        gist=gist,
    )


def assemble_pack(
    records: Sequence[PackRecordInput],
    *,
    namespace: str | None,
    user: UserContext | None,
    tier: int,
    state: str | None = None,
    window_limit: int | None = None,
    window_truncated: bool = False,
    max_records: int | None = None,
    max_entry_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_work_bytes: int | None = None,
) -> PackResult:
    """Compose a pack from records the caller already read.

    Raises :class:`AgentPackScopeError` when the caller may not export the
    namespace, :class:`AgentPackArgumentError` for a malformed or
    out-of-bound argument (a ``max_*`` above its hard cap included),
    :class:`AgentPackTooLargeError` when the total bound cannot be honored
    and :class:`AgentPackCollisionError` when no safe name exists. A
    record that fails a gate or cannot be rendered is skipped and counted
    in ``skipped`` (a hostile value of any kind, an over-long field
    included, makes only its own record unreadable, never the export); an
    entry over ``max_entry_bytes`` is skipped as ``entry_too_large``.
    Records are rendered in canonical slug order. The total bound is checked
    as entries are added, so an oversized pack stops early. Rendering stops
    at the first entry that survives past ``max_records``: the first
    ``max_records`` are kept and ``truncated`` is true (records after that
    point are neither rendered nor counted); ``window_truncated`` (the
    caller's read window was full) also sets it.
    """
    tier = _check_tier(tier)
    state_filter = _check_state_filter(state)
    max_records, max_entry_bytes, max_total_bytes, max_work = _resolve_limits(
        max_records, max_entry_bytes, max_total_bytes, max_work_bytes
    )
    if window_limit is not None and (
        isinstance(window_limit, bool) or not isinstance(window_limit, int) or window_limit < 1
    ):
        raise AgentPackArgumentError("window_limit must be a positive integer")
    if not isinstance(window_truncated, bool):
        raise AgentPackArgumentError("window_truncated must be a bool")
    if isinstance(records, (str, bytes)) or not isinstance(records, Sequence):
        raise AgentPackArgumentError("records must be a sequence")
    if len(records) > AGENT_PACK_MAX_RECORDS_HARD_CAP:
        raise AgentPackTooLargeError(
            "too many records supplied", measured_records=len(records), max_records=AGENT_PACK_MAX_RECORDS_HARD_CAP
        )
    resolved_ns = _resolve_namespace(namespace, user)
    assert user is not None  # resolve_read_scope refuses a missing principal

    skipped: Counter[str] = Counter()
    detail: Counter[str] = Counter()
    candidates: list[tuple[bytes, str, PackRecordInput]] = []
    for item in records:
        if not isinstance(item, PackRecordInput) or not isinstance(item.row, Mapping):
            raise AgentPackArgumentError("each record must be a PackRecordInput with a mapping row")
        row = item.row
        try:
            reason = _gate_parent(row, resolved_ns, state_filter, user) or _gate_sources(item.sources)
            if reason:
                skipped[reason] += 1
                continue
            slug = _slug_of(row)
            if _slug_flagged(slug):
                raise _SlugFlagged("slug looks like a credential")
        except MemoryError:
            raise
        except Exception as exc:
            _count_unreadable(exc, skipped, detail)
            continue
        candidates.append((_utf8_key(slug), slug, item))

    # Render in canonical slug order (input order within one slug) so the
    # total bound and the work budget are enforced while the pack grows, and
    # rendering stops at the first entry past the record bound.
    candidates.sort(key=lambda c: c[0])
    built: list[_Built] = []
    truncated = window_truncated
    entry_total = 0
    work_token = _WORK_BUDGET.set([max_work])
    try:
        for index, (_, slug, item) in enumerate(candidates):
            if built and built[-1].slug == slug:
                # Only an unreadable earlier record leaves its slug free for a
                # later one: once a record with this slug is kept, the rest
                # are duplicates and are skipped without being rendered.
                skipped[REASON_RECORD_UNREADABLE] += 1
                detail["DuplicateSlug"] += 1
                continue
            token = _RECORD_BUDGET.set([AGENT_PACK_MAX_RECORD_INPUT_BYTES])
            share_token = _RECORD_WORK.set([max_work * AGENT_PACK_RECORD_WORK_SHARE_PERCENT // 100])
            try:
                entry = _build_entry(slug, item, tier)
            except _BudgetExhausted:
                skipped[REASON_BUDGET_EXHAUSTED] += len(candidates) - index
                truncated = True
                break
            except MemoryError:
                raise
            except Exception as exc:
                _count_unreadable(exc, skipped, detail)
                continue
            finally:
                _RECORD_WORK.reset(share_token)
                _RECORD_BUDGET.reset(token)
            if entry.size > max_entry_bytes:
                skipped[REASON_ENTRY_TOO_LARGE] += 1
                continue
            if len(built) >= max_records:
                truncated = True
                break
            built.append(entry)
            entry_total += entry.size
            if entry_total > max_total_bytes:
                raise AgentPackTooLargeError(
                    "pack exceeds the total size bound", measured_bytes=entry_total, max_total_bytes=max_total_bytes
                )
    finally:
        _WORK_BUDGET.reset(work_token)
    names = resolve_entry_names([b.slug for b in built])
    rows = [
        EntryRow(
            path=entry_path(names[b.slug]),
            slug=b.slug,
            sha256=b.sha256,
            content_hash=b.content_hash,
            revision=b.revision,
            state=b.state,
            subject=b.subject,
        )
        for b in built
    ]
    final = built

    manifest = build_manifest(
        namespace=resolved_ns,
        tier=tier,
        entries=rows,
        state_filter=state_filter,
        window_limit=window_limit,
    )
    index_md = _render_index_md(rows, tier, {b.slug: b.gist for b in final})
    manifest_json = canonical_json(manifest.to_dict()) + "\n"
    total = entry_total + len(index_md.encode("utf-8")) + len(manifest_json.encode("utf-8"))
    if total > max_total_bytes:
        raise AgentPackTooLargeError(
            "pack exceeds the total size bound", measured_bytes=total, max_total_bytes=max_total_bytes
        )
    return PackResult(
        manifest=manifest,
        manifest_json=manifest_json,
        index_md=index_md,
        entries=tuple(PackEntryFile(r.path, b.content) for r, b in zip(rows, final)),
        skipped=tuple(sorted(skipped.items())),
        truncated=truncated,
        total_bytes=total,
        unreadable_detail=tuple(sorted(detail.items())),
    )


# -- Read-path wiring (section 3.10, J2) ---------------------------------------

#: Query-parameter bounds for ``GET /v1/pinakes/packs/export``, mirroring
#: the read verb's naming: the window limit and the tier vocabulary of the
#: read verb, plus the pack's own state vocabulary.
EXPORT_MAX_WINDOW_LIMIT = AGENT_PACK_MAX_RECORDS_HARD_CAP


async def _read_window_rows(
    records_repo: Any,
    tx: Any,
    *,
    namespace: str,
    state: str | None,
    window: int,
) -> tuple[list[Mapping[str, Any]], bool]:
    """Read one record window in slug order through the ABC, capped at ``window``.

    The call mirrors the read verb: it passes the explicit ``state`` filter
    together with the full servable set so the query narrows in one place.
    The ABC requires the two to agree (``_state_filter_clause`` refuses a
    state outside the set), so a filtered read names exactly its one state
    and an unfiltered read names the whole servable set.
    """
    states = [state] if state is not None else sorted(SERVABLE_STATES)
    rows = await records_repo.list_records(
        tx,
        namespace=namespace,
        state=state,
        states=states,
        limit=window,
    )
    return list(rows), len(rows) >= window


async def _read_tier2_rows(
    records_repo: Any,
    tx: Any,
    *,
    namespace: str,
    state: str | None,
    user: UserContext,
    row: Mapping[str, Any],
) -> PackRecordInput:
    """Read complete child collections or leave the record for assembly to reject."""
    incomplete = PackRecordInput(row)
    try:
        if _gate_parent(row, namespace, state, user):
            return incomplete
        slug = _slug_of(row)
        if _slug_flagged(slug):
            return incomplete
        remaining = AGENT_PACK_MAX_RECORD_INPUT_BYTES - _text_size(row)
    except _RecordUnreadable:
        return incomplete
    if remaining < 0:
        return incomplete

    # _text_size counts mapping keys, including these required keys on every row.
    claim_limit = remaining // (len("claim_index") + len("claim_text")) + 1
    claims = await records_repo.list_claims(tx, namespace=namespace, slug=slug, limit=claim_limit)
    if len(claims) >= claim_limit:
        return incomplete
    try:
        remaining -= _text_size(claims)
    except _RecordUnreadable:
        return incomplete
    if remaining < 0:
        return incomplete
    source_limit = remaining // len("source_memory_id") + 1
    sources = await records_repo.list_record_sources(tx, namespace=namespace, slug=slug, limit=source_limit)
    if len(sources) >= source_limit:
        return incomplete
    try:
        if _text_size(sources) > remaining:
            return incomplete
    except _RecordUnreadable:
        return incomplete
    return PackRecordInput(row, claims, sources)


async def _gate_current_sources(
    backend: Any,
    records_repo: Any,
    tx: Any,
    inputs: list[PackRecordInput],
    *,
    namespace: str,
    state: str | None,
    user: UserContext | None,
    tier: int,
) -> list[PackRecordInput]:
    """Withhold, at every tier, a record one of whose sources is vault data.

    A source counts by the state recorded on the record and by the memory as
    stored now. The withheld record is handed on with a sealed source, so that
    assembly counts it as ``source_vaulted``.
    """
    from mnemos.domain.portability.archives import any_protected_now

    checked: list[PackRecordInput] = []
    for item in inputs:
        try:
            sources = item.sources
            if sources is None and tier < 2 and user is not None and not _gate_parent(item.row, namespace, state, user):
                sources = await records_repo.list_record_sources(tx, namespace=namespace, slug=_slug_of(item.row))
        except _RecordUnreadable:
            checked.append(item)
            continue
        if sources is None:
            checked.append(item)
            continue
        ids = [source.get("source_memory_id") for source in sources if isinstance(source, Mapping)]
        for claim in item.claims or ():
            named = claim.get("source_memory_ids") if isinstance(claim, Mapping) else None
            if isinstance(named, (list, tuple)):
                ids += named
        if _gate_sources(sources) == REASON_SOURCE_VAULTED or await any_protected_now(backend, tx, ids):
            item = PackRecordInput(item.row, item.claims, [{"source_memory_id": "", "vault_state": "sealed"}])
        checked.append(item)
    return checked


def _apply_export_framing(
    result: PackResult,
    *,
    frame: bool,
    max_entry_bytes: int | None = None,
    max_total_bytes: int | None = None,
) -> PackResult:
    """Wrap entry and index text in the untrusted-data frame when ``frame`` is true.

    The frame is part of the delivered bytes, so the manifest is rebuilt over
    them: each entry's ``sha256`` and the pack digest describe exactly the text
    the caller receives, and :func:`verify_pack` passes on a framed export. The
    record ``content_hash`` and every other manifest field are unchanged. The
    frame is a fixed, deterministic wrapper (the same caller reading the same
    records gets the same bytes), and the total bound is re-checked against the
    framed size.
    """
    if not frame:
        return result
    from mnemos.core.injection_defense import frame_untrusted

    framed_entries = tuple(PackEntryFile(item.path, frame_untrusted(item.content)) for item in result.entries)
    if max_entry_bytes is not None:
        for item in framed_entries:
            size = len(item.content.encode("utf-8"))
            if size > max_entry_bytes:
                raise AgentPackTooLargeError(
                    "a framed entry exceeds the per-entry size bound",
                    measured_bytes=size,
                    max_entry_bytes=max_entry_bytes,
                )
    rows = tuple(
        replace(row, sha256=compute_entry_sha256(item.content))
        for row, item in zip(result.manifest.entries, framed_entries)
    )
    draft = replace(result.manifest, entries=rows, pack_digest="")
    manifest = replace(draft, pack_digest=compute_pack_digest(draft.to_dict()))
    manifest_json = canonical_json(manifest.to_dict()) + "\n"
    index_md = frame_untrusted(result.index_md)
    total = (
        sum(len(item.content.encode("utf-8")) for item in framed_entries)
        + len(index_md.encode("utf-8"))
        + len(manifest_json.encode("utf-8"))
    )
    if max_total_bytes is not None and total > max_total_bytes:
        raise AgentPackTooLargeError(
            "pack exceeds the total size bound", measured_bytes=total, max_total_bytes=max_total_bytes
        )
    return PackResult(
        manifest=manifest,
        manifest_json=manifest_json,
        index_md=index_md,
        entries=framed_entries,
        skipped=result.skipped,
        truncated=result.truncated,
        total_bytes=total,
        unreadable_detail=result.unreadable_detail,
    )


async def export_agent_pack(
    backend: Any,
    *,
    namespace: str | None,
    user: UserContext | None,
    tier: int = 2,
    state: str | None = None,
    limit: int | None = None,
    max_records: int | None = None,
    max_entry_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_work_bytes: int | None = None,
    frame: bool | None = None,
) -> tuple[PackResult, dict[str, Any]]:
    """Export one namespace's compiled records as an agent pack (section 3.10).

    The J2 read path: resolve the namespace fence through
    :func:`resolve_read_scope`, read the window through
    ``require_pinakes_records`` (``list_records``, plus tier-2
    ``list_claims`` / ``list_record_sources`` inside the same transaction),
    compose the pack with :func:`assemble_pack` (gates, redaction, bounds,
    skip accounting), and wrap entry and index text in the untrusted-data
    frame when the caller's read policy frames retrieved text. The frame is
    part of the delivered bytes: the manifest entry hashes and the pack digest
    are computed over the framed text, so :func:`verify_pack` passes on a
    framed export. Tier 0 and tier 1
    exports issue no claim reads; every tier reads the sources, and withholds a
    record whose source memory is vault data now.

    Returns ``(pack, envelope_accounting)`` where the accounting carries
    ``skipped`` (reason counts), ``unreadable_detail`` (exception names),
    ``truncated`` and the ``window`` echo (the record-window ``limit`` the
    ABC enforced and whether it filled).
    """
    from mnemos.persistence.base import require_pinakes_records

    tier = _check_tier(tier)
    state_filter = _check_state_filter(state)
    window = _bounded("limit", limit, 1000, EXPORT_MAX_WINDOW_LIMIT)
    records_repo = require_pinakes_records(backend)
    total_limit, entry_bytes_limit, total_bytes_limit, _ = _resolve_limits(
        max_records, max_entry_bytes, max_total_bytes, max_work_bytes
    )
    cap = min(window, total_limit)
    resolved_ns = _resolve_namespace(namespace, user)
    async with backend.transactional() as tx:
        rows, window_truncated = await _read_window_rows(
            records_repo, tx, namespace=resolved_ns, state=state_filter, window=cap
        )
        inputs: list[PackRecordInput] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            if tier == 2:
                assert user is not None
                item = await _read_tier2_rows(
                    records_repo, tx, namespace=resolved_ns, state=state_filter, user=user, row=row
                )
            else:
                item = PackRecordInput(row)
            inputs.append(item)
        inputs = await _gate_current_sources(
            backend, records_repo, tx, inputs, namespace=resolved_ns, state=state_filter, user=user, tier=tier
        )
    pack_kwargs: dict[str, Any] = {
        "max_records": max_records,
        "max_entry_bytes": max_entry_bytes,
        "max_total_bytes": max_total_bytes,
        "max_work_bytes": max_work_bytes,
        "window_limit": cap,
        "window_truncated": window_truncated,
    }
    pack = assemble_pack(inputs, namespace=resolved_ns, user=user, tier=tier, state=state_filter, **pack_kwargs)
    if frame is None:
        frame = should_frame_data(caller_is_root=is_root(user))
    framed = _apply_export_framing(
        pack, frame=bool(frame), max_entry_bytes=entry_bytes_limit, max_total_bytes=total_bytes_limit
    )
    accounting: dict[str, Any] = {
        "skipped": {reason: count for reason, count in pack.skipped},
        "unreadable_detail": {name: count for name, count in pack.unreadable_detail},
        "truncated": pack.truncated,
        "window": {"limit": cap, "exhausted": window_truncated},
    }
    return framed, accounting


def pack_envelope(pack: PackResult, accounting: Mapping[str, Any]) -> dict[str, Any]:
    """Return the REST envelope for an export (section 3.10).

    ``{format, manifest, entries: [{path, content}], accounting}`` — the
    ``skipped`` counts and the ``truncated`` flag live here, never in pack
    bytes, so the manifest stays a pure function of the exported set.
    """
    return {
        "format": AGENT_PACK_FORMAT,
        "manifest": pack.manifest.to_dict(),
        "entries": [{"path": item.path, "content": item.content} for item in pack.entries],
        "accounting": {
            "skipped": dict(accounting.get("skipped", {})),
            "truncated": bool(accounting.get("truncated", False)),
            "window": dict(accounting.get("window", {})),
        },
    }


# -- Offline verify (section 3.9) ----------------------------------------------


def _entry_field_drift(item: Mapping[str, Any]) -> set[str]:
    """Drift codes for a manifest entry's own fields (content hash and slug)."""
    codes: set[str] = set()
    chash = item.get("content_hash")
    if not isinstance(chash, str) or not _HEX64.fullmatch(chash):
        codes.add(DRIFT_BAD_CONTENT_HASH)
    slug = item.get("slug")
    try:
        if not isinstance(slug, str) or normalize_slug(slug) != slug:
            codes.add(DRIFT_UNKNOWN_FORMAT)
        elif _slug_flagged(slug):
            codes.add(DRIFT_SLUG_FLAGGED)
    except MemoryError:
        raise
    except Exception:
        codes.add(DRIFT_UNKNOWN_FORMAT)
    return codes


def verify_pack(
    manifest: Mapping[str, Any],
    entry_contents: Mapping[str, str],
    entry_files: Sequence[str] | None = None,
) -> VerifyResult:
    """Verify a pack offline and return every drift code found.

    ``manifest`` is the parsed ``manifest.json``; ``entry_contents`` maps
    each ``entries/<name>.md`` path to its text; ``entry_files`` (optional)
    lists every file found under ``entries/`` so an extra file is caught.
    An unknown format stops the check at once. Every listed path must be
    exactly ``entries/<name>.md`` and pass the name rules; every entry's
    ``content_hash`` must be 64 lowercase hex characters and its slug must
    be canonical and not credential-shaped. A file present in
    ``entry_contents`` or ``entry_files`` but not listed is an extra file,
    so omitting ``entry_files`` does not hide one.
    """
    if not isinstance(entry_contents, Mapping) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in entry_contents.items()
    ):
        raise AgentPackArgumentError("entry_contents must map paths to text")
    if entry_files is not None and (
        not isinstance(entry_files, (list, tuple)) or not all(isinstance(f, str) for f in entry_files)
    ):
        raise AgentPackArgumentError("entry_files must be a list or tuple of strings")
    codes: set[str] = set()
    if not isinstance(manifest, Mapping) or manifest.get("format") != AGENT_PACK_FORMAT:
        return VerifyResult(False, (DRIFT_UNKNOWN_FORMAT,))
    listed = manifest.get("entries")
    if not isinstance(listed, (list, tuple)):
        return VerifyResult(False, (DRIFT_UNKNOWN_FORMAT,))
    paths: set[str] = set()
    for item in listed:
        if not isinstance(item, Mapping) or not isinstance(item.get("path"), str):
            codes.add(DRIFT_UNKNOWN_FORMAT)
            continue
        path = item["path"]
        if path in paths:
            codes.add(DRIFT_UNKNOWN_FORMAT)
        paths.add(path)
        try:
            parse_entry_path(path)
        except AgentPackNameError:
            codes.add(DRIFT_UNSAFE_NAME)
            continue
        if path not in entry_contents:
            codes.add(DRIFT_MISSING_ENTRY)
            continue
        codes.update(_entry_field_drift(item))
        expected = item.get("sha256")
        content = entry_contents[path]
        if not isinstance(expected, str):
            codes.add(DRIFT_UNKNOWN_FORMAT)
        else:
            try:
                if compute_entry_sha256(content) != expected:
                    codes.add(DRIFT_HASH_MISMATCH)
            except AgentPackArgumentError:
                codes.add(DRIFT_HASH_MISMATCH)
    present = set(entry_contents) | set(entry_files or ())
    if present - paths:
        codes.add(DRIFT_EXTRA_FILE)
    digest = manifest.get("pack_digest")
    if not isinstance(digest, str):
        codes.add(DRIFT_UNKNOWN_FORMAT)
    else:
        try:
            if compute_pack_digest(manifest) != digest:
                codes.add(DRIFT_DIGEST_MISMATCH)
        except AgentPackArgumentError:
            codes.add(DRIFT_UNKNOWN_FORMAT)
    ordered = tuple(sorted(codes))
    return VerifyResult(not ordered, ordered)


# -- Import round trip (section 3.9) ------------------------------------------

#: Per-record import outcome codes. ``imported`` wrote a revision;
#: ``conflict_skipped`` saw a fence mismatch and left the stored row alone;
#: ``refused`` failed pre-write checks and wrote nothing.
IMPORT_OUTCOME_IMPORTED = "imported"
IMPORT_OUTCOME_CONFLICT_SKIPPED = "conflict_skipped"
IMPORT_OUTCOME_REFUSED = "refused"

#: Every outcome this module can report for one record.
IMPORT_OUTCOMES: tuple[str, ...] = (
    IMPORT_OUTCOME_IMPORTED,
    IMPORT_OUTCOME_CONFLICT_SKIPPED,
    IMPORT_OUTCOME_REFUSED,
)

#: Rebuild batch size: one import writes its records in batches of this many,
#: each batch its own transaction, so a failed batch rolls back only itself.
IMPORT_BATCH_SIZE = 50

#: The state every imported record lands in: never published, never skipped
#: past the review lifecycle.
IMPORT_STATE = "compiled"

#: The import envelope must stay inside this many records; a wider envelope
#: is refused before anything is read or written.
_IMPORT_MAX_RECORDS = AGENT_PACK_MAX_RECORDS_HARD_CAP


def _import_sort_key(text: str) -> bytes:
    """Sort key for import outcomes: canonical UTF-8 code-point order."""
    return text.encode("utf-8", errors="surrogatepass")


@dataclass(frozen=True)
class ImportRecordInput:
    """One record an import writes: the stored field set, not entry text.

    ``claims`` and ``sources`` default to empty lists so a bare header still
    validates through the same pre-write pass the write path applies.
    """

    slug: str
    subject: str | None = None
    gist: str | None = None
    body: str | None = None
    entities: Sequence[str] = ()
    valid_from: Any = None
    valid_until: Any = None
    confidence: float = 0.0
    content_hash: str = ""
    permission: Mapping[str, Any] | None = None
    compiler_version: str = "unknown"
    compiled_at: Any = None
    claims: Sequence[Mapping[str, Any]] = ()
    sources: Sequence[Mapping[str, Any]] = ()
    #: The revision the pack's manifest names for this record (storage-local
    #: identity of the exporting side); ``None`` when unknown.
    pack_revision: int | None = None


@dataclass(frozen=True)
class ImportRecordOutcome:
    """One record's import outcome: the stable code plus the typed reason.

    ``detail`` carries the exception class name behind a rolled-back batch
    (never a message or a value), so a refusal is diagnosable.
    """

    outcome: str
    reason: str | None = None
    detail: str | None = None


@dataclass(frozen=True)
class ImportResult:
    """The import accounting: per-record outcomes plus the write counts."""

    outcomes: tuple[tuple[str, ImportRecordOutcome], ...]
    imported: int
    conflict_skipped: int
    refused: int

    def for_slug(self, slug: str) -> ImportRecordOutcome | None:
        """Return the outcome recorded for ``slug``, or ``None``."""
        for name, outcome in self.outcomes:
            if name == slug:
                return outcome
        return None


def import_batch_size(value: Any = None) -> int:
    """Return the bounded rebuild batch size for ``value`` (default 50)."""
    if value is None:
        return IMPORT_BATCH_SIZE
    if isinstance(value, bool) or not isinstance(value, int):
        raise AgentPackArgumentError("batch_size must be an integer")
    if value < 1 or value > _IMPORT_MAX_RECORDS:
        raise AgentPackArgumentError(f"batch_size must be between 1 and {_IMPORT_MAX_RECORDS}")
    return value


def _import_text(value: Any, field: str) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise AgentPackArgumentError(f"{field} is not valid UTF-8") from exc
    raise AgentPackArgumentError(f"{field} must be text or None")


def _import_entities(value: Any) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)) or any(not isinstance(v, str) or not v for v in value):
        raise AgentPackArgumentError("entities must be a list of non-empty text")
    if len(value) > 1024:
        raise AgentPackArgumentError("entities must hold at most 1024 items")
    return list(value)


def _import_confidence(value: Any) -> float:
    if isinstance(value, bool):
        raise AgentPackArgumentError("confidence must be a number")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise AgentPackArgumentError("confidence must be a number") from exc
    if number != number or number in (float("inf"), float("-inf")):
        raise AgentPackArgumentError("confidence must be finite")
    if not 0.0 <= number <= 1.0:
        raise AgentPackArgumentError("confidence must be between 0 and 1")
    return number


def _import_claims(value: Any) -> list[Mapping[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise AgentPackArgumentError("claims must be a list")
    if len(value) > 1024:
        raise AgentPackArgumentError("claims must hold at most 1024 items")
    out: list[Mapping[str, Any]] = []
    for claim in value:
        if not isinstance(claim, Mapping):
            raise AgentPackArgumentError("each claim must be a mapping")
        out.append(claim)
    return out


def _import_sources(value: Any) -> list[Mapping[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise AgentPackArgumentError("sources must be a list")
    if len(value) > 4096:
        raise AgentPackArgumentError("sources must hold at most 4096 items")
    out: list[Mapping[str, Any]] = []
    for source in value:
        if not isinstance(source, Mapping):
            raise AgentPackArgumentError("each source must be a mapping")
        out.append(source)
    return out


def _checked_import_record(item: Any) -> ImportRecordInput:
    """Check one import record's shape and bounds; raise before any write."""
    if not isinstance(item, (ImportRecordInput, Mapping)):
        raise AgentPackArgumentError("each record must be an ImportRecordInput or a mapping")
    get = (lambda name: getattr(item, name)) if isinstance(item, ImportRecordInput) else item.get
    slug = get("slug")
    if not isinstance(slug, str) or normalize_slug(slug) != slug:
        raise AgentPackArgumentError("record slug is not a canonical slug")
    if _slug_flagged(slug):
        raise AgentPackArgumentError("record slug is not allowed")
    content_hash = get("content_hash")
    if not isinstance(content_hash, str) or not _HEX64.fullmatch(content_hash):
        raise AgentPackArgumentError("record content_hash must be 64 lowercase hex characters")
    compiler_version = get("compiler_version")
    if compiler_version is not None and not isinstance(compiler_version, str):
        raise AgentPackArgumentError("compiler_version must be text or None")
    permission = get("permission")
    if permission is not None and not isinstance(permission, Mapping):
        raise AgentPackArgumentError("permission must be a mapping or None")
    return ImportRecordInput(
        slug=slug,
        subject=_import_text(get("subject"), "subject"),
        gist=_import_text(get("gist"), "gist"),
        body=_import_text(get("body"), "body"),
        entities=_import_entities(get("entities")),
        valid_from=get("valid_from"),
        valid_until=get("valid_until"),
        confidence=_import_confidence(get("confidence")),
        content_hash=content_hash,
        permission=permission,
        compiler_version=compiler_version if isinstance(compiler_version, str) and compiler_version else "unknown",
        compiled_at=get("compiled_at"),
        claims=_import_claims(get("claims")),
        sources=_import_sources(get("sources")),
        pack_revision=_import_pack_revision(get("pack_revision")),
    )


def _import_pack_revision(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _MAX_RENDERED_INT:
        raise AgentPackArgumentError("pack_revision must be a bounded non-negative integer")
    return value


def check_import_records(records: Sequence[Any]) -> tuple[ImportRecordInput, ...]:
    """Check every import record before the first write; raise on the first bad one.

    A refused envelope writes nothing: the caller runs this (and the verify
    preflight) before opening the first batch transaction.
    """
    if isinstance(records, (str, bytes)) or not isinstance(records, Sequence):
        raise AgentPackArgumentError("records must be a sequence")
    if len(records) > _IMPORT_MAX_RECORDS:
        raise AgentPackTooLargeError(
            "too many records to import", measured_records=len(records), max_records=_IMPORT_MAX_RECORDS
        )
    checked = [_checked_import_record(item) for item in records]
    slugs = [item.slug for item in checked]
    if len(set(slugs)) != len(slugs):
        raise AgentPackArgumentError("record slugs must be unique")
    return tuple(checked)


def resolve_import_namespace(namespace: str | None, user: UserContext | None) -> str:
    """Resolve the one namespace an import writes into (the write fence).

    A caller with no principal names no namespace; a non-root caller writes
    only its own namespace; root writes any named namespace. The envelope's
    own namespace is recorded fact, never a write fence.
    """
    if user is not None and not isinstance(user, UserContext):
        raise AgentPackArgumentError("user must be a UserContext or None")
    if user is None:
        raise AgentPackScopeError("no principal is attached, so no namespace can be written")
    if namespace is not None:
        if not isinstance(namespace, str) or not namespace.strip():
            raise AgentPackArgumentError("namespace must be a non-empty string")
        resolved = namespace.strip()
        if len(resolved) > 128:
            raise AgentPackArgumentError("namespace must be at most 128 characters")
        if user.role != "root" and resolved != user.namespace:
            raise AgentPackScopeError("namespace is outside the caller's scope")
        return resolved
    if not isinstance(user.namespace, str) or not user.namespace:
        raise AgentPackArgumentError("caller namespace must be a non-empty string")
    return user.namespace


# -- Parse a pack entry back into a record (section 3.9) -----------------------

_ENTRY_HEADINGS = ("## Gist", "## Body", "## Entities", "## Validity", "## Claims", "## Provenance")
_CLAIM_HEADING = re.compile(r"### Claim (\d{1,19})")
_SOURCE_LINE = re.compile(r"- Source (.+) version (-?\d{1,19}|unknown) hash (\S+)")
_CODE_SPAN = re.compile(r"(`+)(.*)\1", re.DOTALL)

#: Reasons a re-import reports for a record that already exists in the target.
IMPORT_REASON_UNCHANGED = "unchanged"
IMPORT_REASON_STORED_NOT_OLDER = "stored_not_older"
IMPORT_REASON_STALE = "stale"
#: The stored record carries a permission document or a non-open source, which a rebuild would drop.
IMPORT_REASON_STORED_RESTRICTED = "stored_restricted"


def _unescape_markdown(text: str) -> str:
    """Invert the backslash escapes :func:`escape_markdown_block` adds.

    Every backslash in the source text is doubled and every added escape
    precedes a non-backslash character, so dropping each backslash and
    keeping the next character literally restores the escaped text exactly.
    """
    out: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char == "\\" and index + 1 < len(text):
            out.append(text[index + 1])
            index += 2
        else:
            out.append(char)
            index += 1
    return "".join(out)


def _unframe_entry(content: str) -> str:
    """Return ``content`` without the untrusted-data frame an export may add."""
    from mnemos.core.injection_defense import FRAME_CLOSE, FRAME_OPEN

    prefix = FRAME_OPEN + "\n"
    suffix = "\n" + FRAME_CLOSE
    if len(content) >= len(prefix) + len(suffix) and content.startswith(prefix) and content.endswith(suffix):
        return content[len(prefix) : -len(suffix)]
    return content


def _parse_instant(text: str) -> datetime | None:
    if text == "none" or text == "unknown":
        return None
    canonical = normalize_instant(text)
    if canonical is None:
        raise ValueError("instant has no canonical form")
    return datetime.fromisoformat(canonical.replace("Z", "+00:00"))


def _decode_code_span(text: str) -> Any:
    match = _CODE_SPAN.fullmatch(text)
    if match is None:
        raise ValueError("not a code span")
    return json.loads(match.group(2))


def _strip_prefix(line: str, prefix: str) -> str:
    if not line.startswith(prefix):
        raise ValueError("unexpected line")
    return line[len(prefix) :]


def _parse_sections(lines: list[str]) -> dict[str, list[str]]:
    positions = [i for i, line in enumerate(lines) if line in _ENTRY_HEADINGS]
    names = [lines[i] for i in positions]
    if names != sorted(set(names), key=_ENTRY_HEADINGS.index):
        raise ValueError("sections are out of order")
    if "## Validity" not in names or "## Provenance" not in names:
        raise ValueError("not a tier 2 entry")
    if len(lines) < 4 or lines[1] != "" or not lines[2].startswith("Slug: ") or lines[3] != "":
        raise ValueError("bad entry header")
    if positions[0] != 4:
        raise ValueError("bad entry header")
    sections: dict[str, list[str]] = {}
    for n, start in enumerate(positions):
        last = n + 1 == len(positions)
        end = len(lines) if last else positions[n + 1] - 1
        if not last and lines[end] != "":
            raise ValueError("sections are not blank separated")
        body = lines[start + 1 : end]
        if not body or body[0] != "":
            raise ValueError("section has no blank after its heading")
        sections[names[n]] = body[1:]
    return sections


def _parse_claims(section: list[str]) -> list[dict[str, Any]]:
    heads = [i for i, line in enumerate(section) if _CLAIM_HEADING.fullmatch(line)]
    if not heads or heads[0] != 0:
        raise ValueError("claims section has no claim")
    claims: list[dict[str, Any]] = []
    for n, start in enumerate(heads):
        last = n + 1 == len(heads)
        end = len(section) if last else heads[n + 1] - 1
        if not last and section[end] != "":
            raise ValueError("claims are not blank separated")
        block = section[start + 1 : end]
        match = _CLAIM_HEADING.fullmatch(section[start])
        assert match is not None
        src = next((i for i, line in enumerate(block) if line.startswith("- Sources: ")), None)
        if src is None or src < 3 or block[0] != "" or block[src - 1] != "":
            raise ValueError("claim has no text or no sources line")
        claim: dict[str, Any] = {
            "claim_index": int(match.group(1)),
            "claim_text": _unescape_markdown("\n".join(block[1 : src - 1])),
        }
        listed = block[src][len("- Sources: ") :]
        claim["source_memory_ids"] = [] if listed == "none" else [_unescape_markdown(x) for x in listed.split(", ")]
        rest = block[src + 1 :]
        pos = 0
        if pos < len(rest) and rest[pos] == "- Quote:":
            pos += 1
            quoted: list[str] = []
            while pos < len(rest) and (rest[pos] == ">" or rest[pos].startswith("> ")):
                quoted.append(rest[pos][2:])
                pos += 1
            claim["quote"] = _unescape_markdown("\n".join(quoted))
        if pos < len(rest) and rest[pos].startswith("- Quote span: "):
            claim["source_span"] = _decode_code_span(rest[pos][len("- Quote span: ") :])
            pos += 1
        if pos < len(rest) and rest[pos].startswith("- Quote hash: "):
            claim["quote_hash"] = _unescape_markdown(rest[pos][len("- Quote hash: ") :])
            pos += 1
        if pos < len(rest) and rest[pos].startswith("- Source hashes: "):
            claim["source_hashes"] = _decode_code_span(rest[pos][len("- Source hashes: ") :])
            pos += 1
        if pos != len(rest):
            raise ValueError("claim has unexpected lines")
        claims.append(claim)
    return claims


def _parse_sources(section: list[str]) -> list[dict[str, Any]]:
    if not section:
        return []
    if section[:3] != ["", "Sources:", ""] or len(section) < 4:
        raise ValueError("bad provenance source list")
    sources: list[dict[str, Any]] = []
    for line in section[3:]:
        match = _SOURCE_LINE.fullmatch(line)
        if match is None:
            raise ValueError("bad provenance source line")
        sid, version, chash = match.groups()
        sources.append(
            {
                "source_memory_id": _unescape_markdown(sid),
                "source_version": None if version == "unknown" else int(version),
                "content_hash": None if chash == "unknown" else _unescape_markdown(chash),
            }
        )
    return sources


def _parse_entry_text(content: str, *, slug: str, subject: str | None, row: Mapping[str, Any]) -> ImportRecordInput:
    """Parse one tier 2 entry file into the record fields it states."""
    if not content.endswith("\n"):
        raise ValueError("entry has no trailing newline")
    lines = content[:-1].split("\n")
    sections = _parse_sections(lines)
    gist = _unescape_markdown("\n".join(sections["## Gist"])) if "## Gist" in sections else None
    body = _unescape_markdown("\n".join(sections["## Body"])) if "## Body" in sections else None
    entities = [_unescape_markdown(_strip_prefix(line, "- ")) for line in sections.get("## Entities", [])]
    validity = sections["## Validity"]
    if len(validity) != 3:
        raise ValueError("bad validity block")
    valid_from = _strip_prefix(validity[0], "- Valid from: ")
    valid_until = _strip_prefix(validity[1], "- Valid until: ")
    confidence = _strip_prefix(validity[2], "- Confidence: ")
    provenance = sections["## Provenance"]
    if len(provenance) < 2:
        raise ValueError("bad provenance block")
    compiler_version = _unescape_markdown(_strip_prefix(provenance[0], "- Compiler version: "))
    compiled_at = _strip_prefix(provenance[1], "- Compiled at: ")
    claims = _parse_claims(sections["## Claims"]) if "## Claims" in sections else []
    sources = _parse_sources(provenance[2:])
    return ImportRecordInput(
        slug=slug,
        subject=subject,
        gist=gist,
        body=body,
        entities=entities,
        valid_from=_parse_instant(valid_from),
        valid_until=_parse_instant(valid_until),
        confidence=float(confidence),
        content_hash=str(row.get("content_hash")),
        compiler_version=compiler_version,
        compiled_at=_parse_instant(compiled_at),
        claims=claims,
        sources=sources,
        pack_revision=row.get("revision"),
    )


def _without_masked_values(record: ImportRecordInput) -> ImportRecordInput:
    """Drop the redaction marker an export wrote in place of a hash, and mark sources open.

    The export masks hash-shaped values (a 64-hex source hash reads as a
    credential), so the marker stands for a value the pack no longer has.
    Storing the marker as if it were the hash would be wrong; the field is
    stored empty instead. Every source in a pack was open when exported (the
    export skips records with a vaulted source), so imported sources are
    written with the open vault state rather than none.
    """
    sources = [
        {
            "source_memory_id": src["source_memory_id"],
            "source_version": src["source_version"],
            "content_hash": None if src["content_hash"] == _MASKED else src["content_hash"],
            "vault_state": "open",
        }
        for src in record.sources
    ]
    claims: list[dict[str, Any]] = []
    for claim in record.claims:
        kept = dict(claim)
        if kept.get("quote_hash") == _MASKED:
            del kept["quote_hash"]
        hashes = kept.get("source_hashes")
        if isinstance(hashes, dict):
            clean = {k: v for k, v in hashes.items() if v != _MASKED}
            if clean:
                kept["source_hashes"] = clean
            else:
                del kept["source_hashes"]
        claims.append(kept)
    return replace(record, sources=sources, claims=claims)


def _render_parsed(record: ImportRecordInput) -> str:
    """Render ``record`` back through the export template (the parse proof)."""
    row = {
        "slug": record.slug,
        "subject": record.subject,
        "gist": record.gist,
        "body": record.body,
        "entities": list(record.entities),
        "valid_from": record.valid_from,
        "valid_until": record.valid_until,
        "confidence": record.confidence,
        "compiler_version": record.compiler_version,
        "compiled_at": record.compiled_at,
    }
    return _render_entry(row, list(record.claims), list(record.sources), 2)


def parse_pack_entries(manifest: Mapping[str, Any], entries: Mapping[str, str]) -> tuple[ImportRecordInput, ...]:
    """Derive the import records from a pack's verified entries.

    Every record comes from entry text the manifest hashes cover, with the
    record ``content_hash`` and ``revision`` taken from the manifest row for
    that entry. Each parsed record is rendered back through the export
    template and must reproduce the entry bytes exactly (after removing an
    untrusted-data frame an export may have added), so a record is never
    written from text this module could not have produced. Only tier 2 packs
    carry the claims and provenance an import needs. Raises
    :class:`AgentPackArgumentError` for an entry that does not parse or
    reproduce, before anything is written. Verify the pack first:
    :func:`import_envelope` does.
    """
    if not isinstance(manifest, Mapping) or manifest.get("tier") != 2:
        raise AgentPackArgumentError("only tier 2 packs carry the claims and provenance an import needs")
    listed = manifest.get("entries")
    if not isinstance(listed, (list, tuple)):
        raise AgentPackArgumentError("manifest entries must be a list")
    max_work = _resolve_limits(None, None, None, None)[3]
    listed_slugs = [row.get("slug") for row in listed if isinstance(row, Mapping)]
    if not all(isinstance(x, str) for x in listed_slugs) or len(set(listed_slugs)) != len(listed_slugs):
        raise AgentPackArgumentError("manifest entry slugs must be unique text")
    try:
        names = resolve_entry_names(sorted(listed_slugs, key=_utf8_key))
    except AgentPackNameError as exc:
        raise AgentPackArgumentError("manifest entry names cannot be derived") from exc
    work_token = _WORK_BUDGET.set([max_work])
    records: list[ImportRecordInput] = []
    try:
        for row in listed:
            if not isinstance(row, Mapping):
                raise AgentPackArgumentError("manifest entry must be a mapping")
            slug, path, subject = row.get("slug"), row.get("path"), row.get("subject")
            revision = row.get("revision")
            if not isinstance(slug, str) or not isinstance(path, str) or path not in entries:
                raise AgentPackArgumentError("manifest entry names no entry file")
            if subject is not None and not isinstance(subject, str):
                raise AgentPackArgumentError("manifest entry subject must be text or None")
            if isinstance(revision, bool) or not isinstance(revision, int):
                raise AgentPackArgumentError("manifest entry revision must be an integer")
            if path != entry_path(names[slug]):
                raise AgentPackArgumentError(f"entry {path} is not the file name its slug maps to")
            content = _unframe_entry(entries[path])
            record_token = _RECORD_BUDGET.set([AGENT_PACK_MAX_RECORD_INPUT_BYTES])
            share_token = _RECORD_WORK.set([max_work * AGENT_PACK_RECORD_WORK_SHARE_PERCENT // 100])
            try:
                record = _parse_entry_text(content, slug=slug, subject=subject, row=row)
                reproduced = _render_parsed(record)
            except (_RecordUnreadable, _BudgetExhausted) as exc:
                raise AgentPackArgumentError(f"entry {path} cannot be checked: {exc.reason}") from exc
            except (ValueError, TypeError, IndexError, KeyError, ArithmeticError, AgentPackArgumentError) as exc:
                raise AgentPackArgumentError(f"entry {path} does not parse as an agent pack entry") from exc
            finally:
                _RECORD_WORK.reset(share_token)
                _RECORD_BUDGET.reset(record_token)
            if reproduced != content:
                raise AgentPackArgumentError(f"entry {path} is not reproducible from its parsed fields")
            records.append(_without_masked_values(record))
    finally:
        _WORK_BUDGET.reset(work_token)
    return check_import_records(records)


def _check_import_bounds(entries: Any) -> None:
    """Hold an import to the export bounds before any entry is hashed or parsed."""
    if not isinstance(entries, Mapping) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in entries.items()
    ):
        raise AgentPackArgumentError("entries must map paths to text")
    max_records, max_entry, max_total, _ = _resolve_limits(None, None, None, None)
    if len(entries) > max_records:
        raise AgentPackTooLargeError(
            "too many entries to import", measured_records=len(entries), max_records=max_records
        )
    total = 0
    for value in entries.values():
        size = len(value.encode("utf-8", errors="surrogatepass"))
        if size > max_entry:
            raise AgentPackTooLargeError(
                "an entry is over the per-entry size bound", measured_bytes=size, max_entry_bytes=max_entry
            )
        total += size
    if total > max_total:
        raise AgentPackTooLargeError(
            "the entries exceed the total size bound", measured_bytes=total, max_total_bytes=max_total
        )


def _any_restricted_source(rows: Any) -> bool:
    """True when a stored provenance row carries a vault state other than open."""
    for row in rows or ():
        state = row.get("vault_state") if isinstance(row, Mapping) else None
        if state is not None and (not isinstance(state, str) or state.strip().lower() not in _OPEN_VAULT_STATES):
            return True
    return False


def _row_int(value: Any) -> int | None:
    try:
        return None if value is None or isinstance(value, bool) else int(value)
    except (TypeError, ValueError):
        return None


async def _write_import_records(
    backend: Any,
    *,
    namespace: str | None,
    user: UserContext | None,
    records: Sequence[Any],
    batch_size: int | None = None,
) -> ImportResult:
    """Write records derived from a verified pack through the fenced ``replace_record`` path.

    Not a public entry point: callers go through :func:`import_envelope`, so a
    record is always one the pack's own entries state. Every record is
    checked before the first write. Records go in batches of ``batch_size``
    (default :data:`IMPORT_BATCH_SIZE`), each batch its own transaction. A
    record that does not exist yet is created with ``expected_revision=None``.
    An existing record with the pack's ``content_hash`` is left alone
    (``conflict_skipped``, ``unchanged``). An existing record whose content
    differs is rebuilt only when the pack names a newer revision than the
    stored one, fenced on the stored revision; otherwise it is left alone
    (``conflict_skipped``, ``stored_not_older``), so an import never
    overwrites a newer build. A fence mismatch at write time
    (:class:`StaleContentHash`) is also ``conflict_skipped``. A domain error
    from the write path (``ValueError``, ``TypeError`` or an agent-pack error)
    rolls that batch back and refuses its records with the error class name as
    ``detail``; any other error (a lost connection, a driver failure) is
    logged with its class name and propagates after the batch rolls back, so
    earlier committed batches stay committed and the failure is never reported
    as a per-record refusal. Every imported record lands in the ``compiled``
    state.
    """
    checked = check_import_records(records)
    target = resolve_import_namespace(namespace, user)
    size = import_batch_size(batch_size)
    from mnemos.persistence.base import StaleContentHash as _Fence
    from mnemos.persistence.base import require_pinakes_records

    repo = require_pinakes_records(backend)
    outcomes: list[tuple[str, ImportRecordOutcome]] = []
    for start in range(0, len(checked), size):
        fresh = list(checked[start : start + size])
        # Per-batch outcomes stay local until the batch transaction commits:
        # a failed batch rolls back every write it made, so the whole fresh
        # set is refused together and no partial outcome survives.
        batch_outcomes: list[tuple[str, ImportRecordOutcome]] = []
        skipped_here: set[str] = set()
        try:
            async with backend.transactional() as tx:
                for item in fresh:
                    stored = await repo.get_record(tx, namespace=target, slug=item.slug)
                    expected: int | None = None
                    if stored is not None:
                        stored_revision = _row_int(stored.get("revision"))
                        if stored.get("content_hash") == item.content_hash:
                            reason = IMPORT_REASON_UNCHANGED
                        elif (
                            stored_revision is None
                            or item.pack_revision is None
                            or item.pack_revision <= stored_revision
                        ):
                            reason = IMPORT_REASON_STORED_NOT_OLDER
                        elif stored.get("permission") is not None or _any_restricted_source(
                            await repo.list_record_sources(tx, namespace=target, slug=item.slug)
                        ):
                            # A pack carries neither permissions nor source
                            # vault state, so a rebuild would silently drop
                            # them: leave such a record alone.
                            reason = IMPORT_REASON_STORED_RESTRICTED
                        else:
                            reason = ""
                            expected = stored_revision
                        if reason:
                            batch_outcomes.append(
                                (item.slug, ImportRecordOutcome(IMPORT_OUTCOME_CONFLICT_SKIPPED, reason))
                            )
                            skipped_here.add(item.slug)
                            continue
                    try:
                        await repo.replace_record(
                            tx,
                            namespace=target,
                            slug=item.slug,
                            subject=item.subject,
                            gist=item.gist,
                            body=item.body,
                            entities=item.entities,
                            valid_from=item.valid_from,
                            valid_until=item.valid_until,
                            confidence=item.confidence,
                            content_hash=item.content_hash,
                            permission=item.permission,
                            compiler_version=item.compiler_version,
                            claims=item.claims,
                            sources=item.sources,
                            state=IMPORT_STATE,
                            expected_revision=expected,
                            compiled_at=item.compiled_at,
                        )
                    except _Fence:
                        batch_outcomes.append(
                            (item.slug, ImportRecordOutcome(IMPORT_OUTCOME_CONFLICT_SKIPPED, IMPORT_REASON_STALE))
                        )
                        skipped_here.add(item.slug)
        except (ValueError, TypeError, AgentPackError) as exc:
            # A domain error: the batch transaction rolled back, so no write
            # in this batch persisted. Skips recorded above wrote nothing and
            # still hold; every other record of the batch is refused together.
            name = _safe_class_name(exc)
            _LOG.warning("agent-pack import batch rolled back: %s", name)
            outcomes.extend(batch_outcomes)
            for item in fresh:
                if item.slug not in skipped_here:
                    outcomes.append((item.slug, ImportRecordOutcome(IMPORT_OUTCOME_REFUSED, "batch_rolled_back", name)))
            continue
        except Exception as exc:
            _LOG.error("agent-pack import failed on infrastructure: %s", _safe_class_name(exc))
            raise
        for item in fresh:
            if item.slug not in skipped_here:
                batch_outcomes.append((item.slug, ImportRecordOutcome(IMPORT_OUTCOME_IMPORTED, None)))
        outcomes.extend(batch_outcomes)
    ordered = sorted(outcomes, key=lambda pair: _import_sort_key(pair[0]))
    tally = {code: 0 for code in IMPORT_OUTCOMES}
    for _, result in ordered:
        tally[result.outcome] += 1
    return ImportResult(
        outcomes=tuple(ordered),
        imported=tally[IMPORT_OUTCOME_IMPORTED],
        conflict_skipped=tally[IMPORT_OUTCOME_CONFLICT_SKIPPED],
        refused=tally[IMPORT_OUTCOME_REFUSED],
    )


async def import_envelope(
    backend: Any,
    *,
    namespace: str | None,
    user: UserContext | None,
    manifest: Mapping[str, Any],
    entries: Mapping[str, str],
    entry_files: Sequence[str] | None = None,
    batch_size: int | None = None,
) -> ImportResult:
    """Verify an export envelope, derive its records from the entries, then write them.

    The records come only from the verified entry text: there is no way to
    supply records of the caller's own. In order: resolve the write fence,
    hold the entries to the export size bounds, run the verify preflight (a
    drifted pack is refused with every manifest slug marked ``refused`` and
    nothing written), parse every entry back into a record that reproduces
    the entry bytes (an entry that does not raises before any write), then
    write through :func:`_write_import_records`. An entry may carry the
    untrusted-data frame an export adds for a framing caller; the verify
    preflight covers the delivered (framed) bytes and the frame is removed
    before parsing. Record permissions are not part of a pack, so an imported
    record carries none.
    """
    resolve_import_namespace(namespace, user)
    import_batch_size(batch_size)
    _check_import_bounds(entries)
    drift = verify_pack(manifest, entries, entry_files)
    if not drift.ok:
        listed = manifest.get("entries") if isinstance(manifest, Mapping) else None
        slugs = sorted(
            {row["slug"] for row in listed if isinstance(row, Mapping) and isinstance(row.get("slug"), str)}
            if isinstance(listed, (list, tuple))
            else set(),
            key=_import_sort_key,
        )
        reason = ",".join(drift.drift_codes)
        return ImportResult(
            outcomes=tuple((slug, ImportRecordOutcome(IMPORT_OUTCOME_REFUSED, reason)) for slug in slugs),
            imported=0,
            conflict_skipped=0,
            refused=len(slugs),
        )
    records = parse_pack_entries(manifest, entries)
    return await _write_import_records(backend, namespace=namespace, user=user, records=records, batch_size=batch_size)


__all__ = [
    "AGENT_PACK_FORMAT",
    "AGENT_PACK_MAX_NAME_BYTES",
    "DRIFT_BAD_CONTENT_HASH",
    "DRIFT_DIGEST_MISMATCH",
    "DRIFT_EXTRA_FILE",
    "DRIFT_HASH_MISMATCH",
    "DRIFT_MISSING_ENTRY",
    "DRIFT_SLUG_FLAGGED",
    "DRIFT_UNKNOWN_FORMAT",
    "DRIFT_UNSAFE_NAME",
    "ENTRIES_DIR",
    "PACK_TIERS",
    "REASON_BUDGET_EXHAUSTED",
    "REASON_RECORD_TOO_COSTLY",
    "REASON_ENTRY_TOO_LARGE",
    "REASON_FIELD_TOO_LARGE",
    "REASON_NAME_COLLISION",
    "REASON_PACK_TOO_LARGE",
    "REASON_PERMISSION_DENIED",
    "REASON_PERMISSION_UNREADABLE",
    "REASON_RECORD_UNREADABLE",
    "REASON_SCOPE_DENIED",
    "REASON_SLUG_FLAGGED",
    "REASON_SOURCE_VAULTED",
    "REASON_STALE",
    "REASON_UNSERVABLE_STATE",
    "REASON_VAULT_NAMESPACE",
    "AgentPackArgumentError",
    "AgentPackCollisionError",
    "AgentPackError",
    "AgentPackNameError",
    "AgentPackScopeError",
    "AgentPackTooLargeError",
    "EntryRow",
    "IMPORT_BATCH_SIZE",
    "IMPORT_OUTCOMES",
    "IMPORT_OUTCOME_CONFLICT_SKIPPED",
    "IMPORT_OUTCOME_IMPORTED",
    "IMPORT_OUTCOME_REFUSED",
    "IMPORT_REASON_STALE",
    "IMPORT_REASON_STORED_RESTRICTED",
    "IMPORT_REASON_STORED_NOT_OLDER",
    "IMPORT_REASON_UNCHANGED",
    "IMPORT_STATE",
    "ImportRecordInput",
    "ImportRecordOutcome",
    "ImportResult",
    "Manifest",
    "PackEntryFile",
    "PackRecordInput",
    "PackResult",
    "VerifyResult",
    "assemble_pack",
    "build_manifest",
    "canonical_json",
    "check_import_records",
    "compute_entry_sha256",
    "compute_pack_digest",
    "entry_path",
    "escape_markdown_block",
    "escape_markdown_line",
    "export_agent_pack",
    "fallback_name",
    "import_batch_size",
    "import_envelope",
    "normalize_decimal",
    "normalize_instant",
    "pack_envelope",
    "parse_entry_path",
    "parse_pack_entries",
    "resolve_entry_names",
    "resolve_import_namespace",
    "slug_to_entry_name",
    "validate_entry_name",
    "verify_pack",
]
