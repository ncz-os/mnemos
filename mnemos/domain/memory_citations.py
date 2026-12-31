"""Citations of a memory: the external sources its content rests on.

A citation is the MIF v1.5.0 ``Citation`` object (specification section
5.4): what kind of source it is (``citationType``), how the source relates
to the memory (``citationRole``), its ``title`` and its ``url``, plus the
optional ``author``, ``date``, ``accessed``, ``relevance`` and ``note``.
The field names are the MIF names, so a stored citation is exported and
imported without a mapping step.

Storage contract
----------------

The list is stored under the reserved metadata key ``citations``. There is
no schema change, so the value is engine-neutral: every shipped backend
(sqlite, postgres, mysql, mariadb, oracle, db2) persists it through the
existing ``metadata`` JSON channel, it is part of the signed audit payload
and of every version snapshot, and it is erased with the row.

One shared validator (:func:`validate_citations`) is the only writer of
that shape. The REST create, bulk-create and PATCH surfaces and the MCP
tools route their ``citations`` argument through it. The four required
fields are never defaulted, guessed or derived from other data: a citation
that lacks one is refused. A generic metadata write that carries the
reserved key in any other shape is refused by
:func:`reject_malformed_reserved_citations`.

Reads are tolerant: :func:`extract_citations` returns the entries of a
stored list that validate and leaves the rest in ``metadata`` untouched.
"""

from __future__ import annotations

import math
import re
import unicodedata
from datetime import date
from typing import Any, Mapping
from urllib.parse import urlsplit

from mnemos.core.stored_metadata import normalize_stored_metadata

#: The reserved metadata key this module owns.
CITATIONS_METADATA_KEY = "citations"

#: The JSON-LD type every stored citation carries.
CITATION_TYPE_NAME = "Citation"

#: Source categories named by the specification.
CITATION_TYPES: tuple[str, ...] = (
    "article",
    "book",
    "paper",
    "website",
    "documentation",
    "repository",
    "video",
    "podcast",
    "specification",
    "dataset",
    "tool",
    "other",
)

#: Relationships of a source to the memory named by the specification.
CITATION_ROLES: tuple[str, ...] = (
    "supports",
    "refutes",
    "background",
    "methodology",
    "contradicts",
    "extends",
    "derived",
    "source",
    "example",
    "review",
)

#: A custom type or role is ``namespace:name``.
CUSTOM_TERM_PATTERN = r"^[a-zA-Z][a-zA-Z0-9]*:[a-zA-Z][a-zA-Z0-9-]*$"

CITATIONS_MAX_ITEMS = 64
CITATION_TERM_MAX_LENGTH = 128
CITATION_TITLE_MAX_LENGTH = 1024
CITATION_URL_MAX_LENGTH = 2048
CITATION_AUTHOR_MAX_LENGTH = 512
CITATION_AUTHORS_MAX_ITEMS = 32
CITATION_NOTE_MAX_LENGTH = 1000

REQUIRED_CITATION_KEYS: tuple[str, ...] = ("citationType", "citationRole", "title", "url")
CITATION_KEYS: frozenset[str] = frozenset(
    {"@type", *REQUIRED_CITATION_KEYS, "author", "date", "accessed", "relevance", "note"}
)

_CUSTOM_TERM_RE = re.compile(CUSTOM_TERM_PATTERN)
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# Scheme, then one or more characters RFC 3986 allows in a URI.
_URI_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+$")
_ENTITY_URN_PREFIX = "urn:mif:entity:"
_ENTITY_TYPES = frozenset({"Person", "Organization", "Technology", "Concept", "File"})
_CUSTOM_ENTITY_TYPE_RE = re.compile(r"^[a-z][a-z0-9-]*$")
_ENTITY_REFERENCE_KEYS = frozenset({"@type", "entity", "entityType", "name", "role"})


class CitationValidationError(ValueError):
    """Raised when a ``citations`` value is malformed.

    ``field`` names the offending part (for example ``"[0].url"`` or
    ``"<list>"``) so the REST and MCP surfaces can answer with a clear
    4xx. The message never repeats the rejected value.
    """

    def __init__(self, message: str, *, field: str = "<list>") -> None:
        super().__init__(message)
        self.field = field


def _text(value: Any, *, field: str, name: str, max_length: int, allow_newlines: bool = False) -> str:
    if not isinstance(value, str):
        raise CitationValidationError(f"{name} must be a string", field=field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise CitationValidationError(f"{name} must be valid UTF-8", field=field) from None
    if len(value) > max_length:
        raise CitationValidationError(f"{name} must be at most {max_length} characters", field=field)
    for ch in value:
        if unicodedata.category(ch) == "Cc" and not (allow_newlines and ch in "\n\t"):
            raise CitationValidationError(f"{name} must not contain control characters", field=field)
    return value


def _term(value: Any, *, field: str, name: str, known: tuple[str, ...]) -> str:
    text = _text(value, field=field, name=name, max_length=CITATION_TERM_MAX_LENGTH)
    if text in known or _CUSTOM_TERM_RE.fullmatch(text):
        return text
    raise CitationValidationError(
        f"{name} must be one of: " + ", ".join(known) + "; or a custom namespace:name value",
        field=field,
    )


def _title(value: Any, *, field: str) -> str:
    text = _text(value, field=field, name="title", max_length=CITATION_TITLE_MAX_LENGTH)
    if not text.strip():
        raise CitationValidationError("title must not be blank", field=field)
    return text


def uri_parts_ok(value: str) -> bool:
    """Check the absolute URI syntax shared by citations and MIF fields."""
    if not _URI_RE.fullmatch(value) or value.count("#") > 1 or re.search(r"%(?![0-9A-Fa-f]{2})", value):
        return False
    try:
        parts = urlsplit(value)
        parts.port  # noqa: B018 - validates the numeric port and its range
    except ValueError:
        return False
    # Brackets delimit an IP literal in the host only. The remaining
    # authority components are userinfo, the registered name and port.
    if any("[" in part or "]" in part for part in (parts.path, parts.query, parts.fragment)):
        return False
    userinfo, _, host = parts.netloc.rpartition("@")
    if any(char in userinfo for char in "@[]"):
        return False
    if "[" in host or "]" in host:
        return re.fullmatch(r"\[[^\[\]%]+\](?::[0-9]*)?", host) is not None
    return True


def _url(value: Any, *, field: str) -> str:
    text = _text(value, field=field, name="url", max_length=CITATION_URL_MAX_LENGTH)
    if not uri_parts_ok(text):
        raise CitationValidationError("url must be an absolute URI (scheme:rest, no spaces)", field=field)
    return text


def _day(value: Any, *, field: str, name: str) -> str:
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value):
        raise CitationValidationError(f"{name} must be a date in YYYY-MM-DD form", field=field)
    try:
        date.fromisoformat(value)
    except ValueError:
        raise CitationValidationError(f"{name} must be a real calendar date", field=field) from None
    return value


def _relevance(value: Any, *, field: str) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CitationValidationError("relevance must be a number from 0 to 1", field=field)
    if value < 0 or value > 1 or (isinstance(value, float) and not math.isfinite(value)):
        raise CitationValidationError("relevance must be a number from 0 to 1", field=field)
    return value


def _entity_reference(value: Any, *, field: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise CitationValidationError("author must be text or an entity reference", field=field)
    unknown = sorted(str(key) for key in value if str(key) not in _ENTITY_REFERENCE_KEYS)
    if unknown:
        raise CitationValidationError("author has unsupported keys: " + ", ".join(unknown), field=field)
    if value.get("@type") != "EntityReference":
        raise CitationValidationError("author @type must be EntityReference", field=field)
    entity = value.get("entity")
    if not isinstance(entity, Mapping) or set(entity) != {"@id"}:
        raise CitationValidationError("author entity must be an object with only @id", field=field)
    entity_id = _text(entity["@id"], field=field, name="author entity @id", max_length=CITATION_AUTHOR_MAX_LENGTH)
    if not entity_id.startswith(_ENTITY_URN_PREFIX):
        raise CitationValidationError(f"author entity @id must start with {_ENTITY_URN_PREFIX}", field=field)
    reference: dict[str, Any] = {}
    for key in value:
        if key == "@type":
            reference[key] = "EntityReference"
        elif key == "entity":
            reference[key] = {"@id": entity_id}
        elif key == "entityType":
            entity_type = _text(value[key], field=field, name="author entityType", max_length=CITATION_TERM_MAX_LENGTH)
            if entity_type not in _ENTITY_TYPES and not _CUSTOM_ENTITY_TYPE_RE.fullmatch(entity_type):
                raise CitationValidationError("author entityType is not a known or custom entity type", field=field)
            reference[key] = entity_type
        else:
            reference[key] = _text(value[key], field=field, name=f"author {key}", max_length=CITATION_AUTHOR_MAX_LENGTH)
    return reference


def _author(value: Any, *, field: str) -> Any:
    if isinstance(value, str):
        return _text(value, field=field, name="author", max_length=CITATION_AUTHOR_MAX_LENGTH)
    if isinstance(value, Mapping):
        return _entity_reference(value, field=field)
    if isinstance(value, (list, tuple)):
        if len(value) > CITATION_AUTHORS_MAX_ITEMS:
            raise CitationValidationError(
                f"author lists at most {CITATION_AUTHORS_MAX_ITEMS} entity references", field=field
            )
        if not value:
            raise CitationValidationError("author lists at least one entity reference", field=field)
        return [_entity_reference(item, field=f"{field}[{index}]") for index, item in enumerate(value)]
    raise CitationValidationError("author must be text, an entity reference or a list of them", field=field)


def validate_citation(value: Any, *, field: str = "[0]") -> dict[str, Any]:
    """Validate one citation and return its stored form.

    The result is a new dict that starts with ``"@type": "Citation"`` and
    then holds the caller's fields in the caller's order with their values
    unchanged. ``@type`` is a constant of the object type, so it is the
    one member written when the caller leaves it out; every other member
    is the caller's own or absent. An optional member given as ``None`` is
    treated as absent.
    """
    if not isinstance(value, Mapping):
        raise CitationValidationError("a citation must be an object", field=field)
    unknown = sorted(str(key) for key in value if str(key) not in CITATION_KEYS)
    if unknown:
        raise CitationValidationError("citation has unsupported keys: " + ", ".join(unknown), field=field)
    if "@type" in value and value["@type"] != CITATION_TYPE_NAME:
        raise CitationValidationError(f"@type must be {CITATION_TYPE_NAME}", field=f"{field}.@type")
    for key in REQUIRED_CITATION_KEYS:
        if value.get(key) is None:
            raise CitationValidationError(f"{key} is required", field=f"{field}.{key}")
    citation: dict[str, Any] = {"@type": CITATION_TYPE_NAME}
    for key in value:
        item, where = value[key], f"{field}.{key}"
        if key == "@type" or item is None:
            continue
        if key == "citationType":
            citation[key] = _term(item, field=where, name=key, known=CITATION_TYPES)
        elif key == "citationRole":
            citation[key] = _term(item, field=where, name=key, known=CITATION_ROLES)
        elif key == "title":
            citation[key] = _title(item, field=where)
        elif key == "url":
            citation[key] = _url(item, field=where)
        elif key == "author":
            citation[key] = _author(item, field=where)
        elif key in ("date", "accessed"):
            citation[key] = _day(item, field=where, name=key)
        elif key == "relevance":
            citation[key] = _relevance(item, field=where)
        else:
            citation[key] = _text(item, field=where, name=key, max_length=CITATION_NOTE_MAX_LENGTH, allow_newlines=True)
    return citation


def validate_citations(value: Any) -> list[dict[str, Any]] | None:
    """Validate a ``citations`` argument and return the stored list.

    ``None`` means the argument was not given and returns ``None``. A list
    (which may be empty) returns a new list of validated citations in the
    caller's order. Anything malformed raises
    :class:`CitationValidationError`; nothing is dropped or repaired.
    """
    if value is None:
        return None
    if not isinstance(value, (list, tuple)):
        raise CitationValidationError("citations must be a list of citation objects")
    if len(value) > CITATIONS_MAX_ITEMS:
        raise CitationValidationError(f"citations holds at most {CITATIONS_MAX_ITEMS} entries")
    return [validate_citation(item, field=f"[{index}]") for index, item in enumerate(value)]


def reject_malformed_reserved_citations(metadata: Any, *, field: str = "metadata.citations") -> None:
    """Refuse a generic metadata write whose ``citations`` key is not the stored shape.

    The reserved key may pass through the generic metadata field only as
    the exact list :func:`validate_citations` would store (non-empty, each
    entry complete, ``@type`` present). Any other value is refused so that
    an unvalidated list never reaches storage under the reserved key.
    """
    if not isinstance(metadata, Mapping) or CITATIONS_METADATA_KEY not in metadata:
        return
    value = metadata[CITATIONS_METADATA_KEY]
    try:
        validated = validate_citations(value)
    except CitationValidationError as exc:
        raise CitationValidationError(
            f"{field} is reserved and must be written through the citations argument: {exc}",
            field=field,
        ) from exc
    if not validated or validated != value:
        raise CitationValidationError(
            f"{field} is reserved and must be written through the citations argument",
            field=field,
        )


def extract_citations(metadata: Any) -> list[dict[str, Any]]:
    """Return the valid citations of a stored metadata mapping.

    Tolerant read helper for responses and export. Entries of the stored
    list that do not validate (a legacy or foreign value) are skipped and
    stay visible in ``metadata``; they are never repaired here.
    """
    if not isinstance(metadata, Mapping):
        return []
    stored = metadata.get(CITATIONS_METADATA_KEY)
    if not isinstance(stored, list):
        return []
    citations: list[dict[str, Any]] = []
    for item in stored[:CITATIONS_MAX_ITEMS]:
        try:
            citations.append(validate_citation(item))
        except CitationValidationError:
            continue
    return citations


#: Where an imported concept's own fields are kept (``mif.ENVELOPE_KEY``).
_MIF_ENVELOPE_KEY = "mif"


def citations_metadata_update(existing_metadata: Any, citations: Any) -> dict[str, Any]:
    """Merge a ``citations`` argument into a metadata mapping, validated here.

    ``None`` leaves the mapping as it is, an empty list removes the key and
    a non-empty list replaces the stored list. The result is a new dict.
    ``existing_metadata`` is read through
    :func:`~mnemos.core.stored_metadata.normalize_stored_metadata`, so a
    stored value that is not a JSON object raises instead of being read as
    empty.
    """
    validated = validate_citations(citations)
    metadata = normalize_stored_metadata(existing_metadata)
    if validated is None:
        return metadata
    if validated:
        metadata[CITATIONS_METADATA_KEY] = validated
    else:
        metadata.pop(CITATIONS_METADATA_KEY, None)
    # A concept imported from MIF keeps its original citations as well, for an
    # unchanged re-export. A stated list replaces or removes those too.
    envelope = metadata.get(_MIF_ENVELOPE_KEY)
    fields = envelope.get("fields") if isinstance(envelope, dict) else None
    if isinstance(fields, dict) and CITATIONS_METADATA_KEY in fields:
        kept = {key: value for key, value in fields.items() if key != CITATIONS_METADATA_KEY}
        metadata[_MIF_ENVELOPE_KEY] = {**envelope, "fields": kept}
    return metadata
