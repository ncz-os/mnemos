"""MNEMOS ↔ MIF v1.5.0 mapping (CHARON native adapter).

A MNEMOS memory row maps to a MIF *concept* in two equivalent representations:

* canonical **Markdown** concept file (YAML frontmatter + body), and
* the lossless **JSON-LD** projection (what the published MIF JSON Schemas
  validate; required keys ``@context``/``@type``/``@id``/``conceptType``/
  ``content``/``created``).

The JSON-LD form is the in-memory pivot: ``memory_to_concept`` builds it,
``concept_to_markdown`` / ``markdown_to_concept`` round-trip it to/from the
canonical ``.md``, and ``concept_to_memory`` reverses it back to a MNEMOS row.
Markdown ↔ JSON-LD is lossless by construction (frontmatter is authoritative).

Preservation: MIF fields that a MNEMOS row has no column for (title,
relationships, temporal, citations, documents, ontology, aliases, entities,
foreign ``properties``/``extensions``, a foreign ``id`` and so on) are kept in
``metadata["mif"]`` on import and written back on export. The envelope is never
read for a redacted vault memory.

Vault rule: a ``namespace == "vault"`` memory NEVER emits its secret body —
``content`` becomes ``[CONTENT ENCRYPTED]`` and provenance/embedding source
text are redacted. This mirrors the redact-at-boundary posture of the F1–F6
security review.

ADR: MNEMOS ``mem_1782679514682_85c817`` (GRAEAE consult e3f81616, 2026-06-28).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import uuid
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from collections.abc import Iterable
from typing import Any
from urllib.parse import quote

import yaml

from mnemos.core.secret_detection import VAULT_NAMESPACE, VAULTED_METADATA_KEY, is_vault_designated
from mnemos.domain.memory_citations import uri_parts_ok
from mnemos.persistence.row_types import decimal_as_int
from mnemos.portability.limits import concept_export_row, import_limits, loads_strict

_SCHEMA_DIR = Path(__file__).parent / "mif_schemas"

logger = logging.getLogger(__name__)

#: Canonical MIF JSON-LD context (a resolvable URI; consumers fetch the term
#: definitions from here). Update in lock-step with the pinned schema release.
MIF_CONTEXT_URI = "https://mif-spec.dev/schema/context.jsonld"
MIF_TYPE = "Concept"

#: Fixed namespace UUID for deterministic MNEMOS-id → UUIDv5. Stable forever:
#: the same ``mem_…`` id always yields the same MIF ``@id``, so export/import
#: round-trips and re-exports do not churn identities.
MNEMOS_UUID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://mnemos.dev/id")

#: Marks a vault memory whose namespace is an ordinary one.
_VAULTED_PROPERTY = "mnemos:vaulted"
VAULT_REDACTED_BODY = "[CONTENT ENCRYPTED]"
VAULT_REDACTED_REF = "redacted"

#: ``summary`` limit in the MIF schema; the full text goes to ``extensions``.
SUMMARY_MAX = 500
SUMMARY_FULL_KEY = "mnemos:summary_full"
UNEXPORTED_KEY = "mnemos:unexported"
#: Unknown frontmatter keys go here: the official converter drops them from the
#: top level, so a bundle that kept them there would fail its round-trip check.
EXTRA_KEY = "mnemos:frontmatter"
#: Memory ``metadata`` key holding the preserved MIF fields (see module doc).
ENVELOPE_KEY = "mif"
#: MNEMOS-only supersession detail (successor id, time, reason, actor).
SUPERSESSION_KEY = "mnemos:supersession"
#: MNEMOS-only derivation lineage (morpheus run, sources, federation peer).
LINEAGE_KEY = "mnemos:lineage"
#: The category decay parameters in force at export (MIF has no sigmoid/floor).
DECAY_KEY = "mnemos:decay"
#: What the export added from MNEMOS data, so import can take it out again.
DERIVED_KEY = "mnemos:derived"
VALID_TIME_KEY = "mnemos:validTime"
CONSOLIDATED_INTO = "mnemos:consolidated-into"
SHAREABLE, FULL = "shareable", "full"
_LINEAGE_FIELDS = ("prov_kind", "morpheus_run_id", "source_memory_ids", "federation_source")
_ENTITY_TYPES = {
    "person": "Person",
    "organization": "Organization",
    "org": "Organization",
    "technology": "Technology",
    "concept": "Concept",
    "file": "File",
}
#: Bundle filenames OKF reserves; they are never concept documents.
RESERVED_FILENAMES = frozenset({"index.md", "log.md"})

# Fields MNEMOS never derives from a row: preserved and restored verbatim.
_AUTHORED_KEYS = (
    "title",
    "ontology",
    "temporal",
    "citations",
    "documents",
    "relationships",
    "aliases",
    "entities",
    "entity",
    "compressedAt",
)
_MARKDOWN_KEYS = (
    "modified",
    "namespace",
    "title",
    "tags",
    "ontology",
    "entity",
    "entities",
    "temporal",
    "provenance",
    "embedding",
    "citations",
    "documents",
    "relationships",
    "aliases",
    "summary",
    "compressedAt",
    "properties",
    "extensions",
)
_KNOWN_KEYS = frozenset(_MARKDOWN_KEYS) | {"@context", "@type", "@id", "conceptType", "content", "created"}
# Provenance members the row mapping itself produces.
_DERIVED_PROVENANCE = frozenset({"@type", "agent", "agentVersion", "sourceType", "sourceRef"})
_NAMESPACE_RE = re.compile(r"[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*")
_DEFAULT_CATEGORIES = (None, "facts", "imported")
# Mirrors the body-link grammar of the official MIF ``okf_validate.py``.
_REL_LINE_RE = re.compile(r"^-\s+([a-z0-9][a-z0-9-]*(?::[a-z0-9][a-z0-9-]*)?)\s+\[[^\]]+\]\(([^)]+)\)\s*$")
#: The concept ``@id`` form the MIF schema accepts.
_CONCEPT_URN_RE = re.compile(r"urn:mif:[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
#: Extension keys only the row mapping writes; a stored envelope never holds them.
_ROW_FEATURE_KEYS = frozenset(
    {SUPERSESSION_KEY, LINEAGE_KEY, DECAY_KEY, DERIVED_KEY, VALID_TIME_KEY, SUMMARY_FULL_KEY, UNEXPORTED_KEY}
)

#: category → MIF base type. **Migration fallback only** — the authoritative
#: source is the native ``mif_type`` field set at ingest/classification (ADR).
#: MIF's triad is *ontological* (nature of the memory), not *topical* (subject),
#: so this map is a best-effort default for legacy rows lacking ``mif_type``.
_CATEGORY_TYPE_MAP = {
    # declarative / context-free knowledge
    "facts": "semantic",
    "infrastructure": "semantic",
    "reference": "semantic",
    "standards": "semantic",
    "patterns": "semantic",
    "preferences": "semantic",
    "solutions": "semantic",
    "decisions": "semantic",
    "documentation": "semantic",
    # time/place-bound records
    "git_commit": "episodic",
    "sessions": "episodic",
    "project_activity": "episodic",
    "graeae_consultation": "episodic",
    # how-to knowledge
    "rules": "procedural",
    "projects": "procedural",
}
_RFC3339_RE = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)")
_VALID_TYPES = frozenset({"semantic", "episodic", "procedural"})

# MNEMOS provenance source-kind → MIF Provenance.sourceType enum.
_SOURCE_TYPE_MAP = {
    "user": "user_explicit",
    "user_explicit": "user_explicit",
    "user_implicit": "user_implicit",
    "agent": "agent_inferred",
    "agent_inferred": "agent_inferred",
    "import": "external_import",
    "external_import": "external_import",
    "system": "system_generated",
    "system_generated": "system_generated",
}


def category_to_mif_type(category: str | None) -> str:
    """Best-effort base type for a legacy row (migration fallback). Unknown →
    ``semantic`` (the safe declarative default)."""
    return _CATEGORY_TYPE_MAP.get((category or "").strip().lower(), "semantic")


def resolve_mif_type(memory: dict[str, Any]) -> str:
    """Authoritative base type, in priority order:

    1. the native ``mif_type`` field (a future dedicated column),
    2. a persisted ``metadata.mif_type`` — the all-backend, no-migration way to
       set an authoritative type at ingest (the existing JSON metadata column
       exists on every backend), so a memory whose true nature differs from its
       category can pin it,
    3. the ``category`` migration fallback (always yields a valid type).
    """
    native = (memory.get("mif_type") or "").strip().lower()
    if native in _VALID_TYPES:
        return native
    meta_type = str(_coerce_meta(memory.get("metadata")).get("mif_type") or "").strip().lower()
    if meta_type in _VALID_TYPES:
        return meta_type
    return category_to_mif_type(memory.get("category"))


def mnemos_id_to_uuid(mem_id: str) -> str:
    """Deterministic UUIDv5 for a MNEMOS id — the MIF ``@id`` (sans urn prefix).
    Same id → same UUID, always."""
    return str(uuid.uuid5(MNEMOS_UUID_NAMESPACE, mem_id))


def _iso(value: Any) -> str | None:
    """Normalize a datetime / ISO string to RFC3339 with explicit offset."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.isoformat()
    s = str(value).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return s
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).isoformat()


def _coerce_meta(metadata: Any) -> dict[str, Any]:
    if isinstance(metadata, dict):
        return metadata
    if isinstance(metadata, str) and metadata.strip():
        try:
            parsed = loads_strict(metadata, label="metadata")
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def _mif_scalar(value: Any, field: str) -> Any:
    """Normalize one MNEMOS-native property value to a MIF-schema scalar.

    The MIF property channel accepts only string/number/boolean. Oracle's
    ``NUMBER`` and Db2's ``DECIMAL`` columns arrive as :class:`Decimal`; an
    integral value becomes ``int``, a fractional value is refused (the
    property is dropped so the concept stays schema-valid) instead of being
    rounded or serialized as a string the schema rejects.

    The Decimal branch gates on the EXACT type (``type(value) is Decimal``),
    not ``isinstance``: a Decimal subclass can override ``__int__`` to raise
    an untyped exception, and only the exact base class guarantees the
    conversion below is safe. A subclass is dropped like a non-scalar value
    (the concept stays schema-valid); it is never coerced through its own
    overrides.
    """
    if type(value) is Decimal:
        as_int = decimal_as_int(value)
        if as_int is None:
            logger.warning("MIF property %s carries a non-integral value %r; dropped", field, value)
            return None
        return as_int
    if isinstance(value, Decimal):
        # A Decimal subclass: dropped, never coerced through its overrides.
        logger.warning("MIF property %s carries a non-Decimal value %r; dropped", field, value)
        return None
    if isinstance(value, float) and not math.isfinite(value):
        # A float that JSON cannot represent (NaN / +/-Inf) is not a valid
        # MIF scalar; drop it rather than emit a value the schema rejects.
        logger.warning("MIF property %s carries a non-finite value %r; dropped", field, value)
        return None
    return value


def namespace_slug(namespace: str) -> str:
    """A MIF-safe form of a MNEMOS namespace (unchanged when already safe)."""
    if _NAMESPACE_RE.fullmatch(namespace):
        return namespace
    parts = [re.sub(r"[^a-zA-Z0-9_-]+", "-", part) for part in namespace.split("/")]
    return "/".join(part for part in parts if part) or "default"


def has_body(memory: dict[str, Any], *, redact_vault: bool = True) -> bool:
    """MIF requires a non-empty body; exporters skip rows without one."""
    if redact_vault and is_vault_designated(memory):
        return True
    return bool(str(memory.get("content") or "").strip())


def _content_sha(content: str) -> str:
    normalized = content.replace("\r\n", "\n").strip()
    return hashlib.sha256(normalized.encode("utf-8", "surrogatepass")).hexdigest()


#: Categories this store itself assigns; other names are the caller's text.
BUILTIN_CATEGORIES = tuple(_CATEGORY_TYPE_MAP)


def carry_content_digest(before: Any, after: Any, content: Any, redacted: Any) -> None:
    """Keep a foreign concept's "body unchanged" mark across redaction.

    The mark is the digest of the body as imported. Redacting an unedited body
    is not an edit, so ``after`` (the redacted metadata) takes the digest of
    the redacted body.
    """
    env = _envelope(before)
    kept = after.get(ENVELOPE_KEY) if isinstance(after, dict) else None
    if env is None or not isinstance(kept, dict) or not isinstance(content, str) or not isinstance(redacted, str):
        return
    recorded = before.get("secret_redact_metadata") if isinstance(before, dict) else None
    if isinstance(recorded, (list, tuple)) and any(
        isinstance(path, (list, tuple)) and tuple(path) == (ENVELOPE_KEY, "content_sha") for path in recorded
    ):
        return
    if env.get("content_sha") == _content_sha(content):
        kept["content_sha"] = _content_sha(redacted)
    else:
        kept.pop("content_sha", None)


def _envelope(metadata: Any) -> dict[str, Any] | None:
    env = _coerce_meta(metadata).get(ENVELOPE_KEY)
    return env if isinstance(env, dict) and env.get("v") == 1 else None


def foreign_concept_id(metadata: Any) -> str | None:
    """The ``@id`` a concept authored elsewhere was imported with, if usable.

    The preserved fields are stored in caller-writable metadata, so the value
    is used only when it has the form the MIF schema requires.
    """
    env = _envelope(metadata)
    value = env.get("id") if env and env.get("foreign") else None
    return value if isinstance(value, str) and _CONCEPT_URN_RE.fullmatch(value) else None


def concept_created(memory: dict[str, Any]) -> datetime | None:
    """The moment a memory's concept states as ``created``, when it parses."""
    env = _envelope(memory.get("metadata"))
    value = (env.get("created") if env and env.get("foreign") else None) or memory.get("created")
    try:
        moment = datetime.fromisoformat(str(_iso(value)))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def concept_urn(memory_id: str) -> str:
    return f"urn:mif:{mnemos_id_to_uuid(str(memory_id))}"


def successor_id(memory: dict[str, Any]) -> str | None:
    """The memory that replaced this one, if any."""
    value = memory.get("consolidated_into") or memory.get("superseded_by")
    return str(value) if value else None


def source_ids(memory: dict[str, Any]) -> list[str]:
    value = memory.get("source_memory_ids") or memory.get("source_memories")
    if isinstance(value, str):
        try:
            value = loads_strict(value, label="source_memory_ids")
        except ValueError:
            return []
    return [str(item) for item in value] if isinstance(value, list) else []


def supersession_from_link(memory: dict[str, Any]) -> bool:
    """True when the supersession came from an authored MIF relationship."""
    record = _coerce_meta(memory.get("metadata")).get("supersession")
    return isinstance(record, dict) and record.get("from") == "mif-link"


def _shareable_provenance(container: dict[str, Any]) -> None:
    """Keep public provenance labels in a concept or a preserved envelope."""
    provenance = container.pop("provenance", None)
    if isinstance(provenance, dict):
        labels = ("@type", "sourceType", "agent", "agentVersion", "confidence", "trustLevel")
        public = {key: provenance[key] for key in labels if isinstance(provenance.get(key), (str, int, float))}
        if public.keys() - {"@type"}:
            container["provenance"] = public


def memory_to_concept(
    memory: dict[str, Any],
    *,
    redact_vault: bool = True,
    context: dict[str, Any] | None = None,
    mode: str = FULL,
) -> dict[str, Any]:
    """Map a MNEMOS memory row to a MIF JSON-LD concept (Level 3 where data
    supports it). The MNEMOS-native fields that have no MIF home are preserved
    under ``properties`` (``mnemos:`` keys) and preserved MIF fields are
    restored from ``metadata.mif``, so the round-trip is lossless."""
    if memory.get("metadata_json") is not None or isinstance(memory.get("metadata"), str):
        memory = concept_export_row(memory)
    is_vault = is_vault_designated(memory) and redact_vault
    if is_vault:
        from mnemos.portability.charon import _redact_vault_row

        memory = _redact_vault_row(memory)
        context = {"refs": (context or {}).get("refs")}
    context = context or {}
    concept = _derive_concept(memory, redact_vault=redact_vault, context=context, mode=mode)
    env = _envelope(memory.get("metadata"))
    if env is not None and not is_vault:
        _apply_envelope(concept, env, memory, mode=mode)
        if mode == SHAREABLE:
            _shareable_provenance(concept)
    _sync_relationships(concept)
    _apply_row_features(
        concept, memory, context, is_vault=is_vault, foreign=bool(env and env.get("foreign")), mode=mode
    )
    _canonical_body(concept)
    _limit_summary(concept)
    return concept


def _canonical_body(concept: dict[str, Any]) -> None:
    """Move whitespace that opens the body into the removable export record.

    The MIF projection holds the body without surrounding whitespace, and the
    official round-trip check compares a file with that projection: a body
    that opens with a space or a tab does not pass it. The opening whitespace
    is kept under ``extensions["mnemos:derived"]`` and put back on import.
    """
    content = concept["content"]
    lead = content[: len(content) - len(content.lstrip())]
    if not lead.strip("\n") or not content.strip():
        return
    extensions = dict(concept.get("extensions") or {})
    derived = extensions.get(DERIVED_KEY)
    extensions[DERIVED_KEY] = {**(derived if isinstance(derived, dict) else {}), "lead": lead}
    concept["extensions"] = extensions
    concept["content"] = content[len(lead) :]


def export_concept(
    memory: dict[str, Any],
    *,
    redact_vault: bool = True,
    context: dict[str, Any] | None = None,
    mode: str = FULL,
) -> dict[str, Any]:
    """:func:`memory_to_concept` for bundle writers: preserved metadata that no
    longer validates (edited by hand) is parked under ``extensions`` instead of
    failing the export or producing an invalid file."""
    if memory.get("metadata_json") is not None:
        memory = concept_export_row(memory)
    concept = memory_to_concept(memory, redact_vault=redact_vault, context=context, mode=mode)
    env = _envelope(memory.get("metadata"))
    if env is None or not validate_concept(concept):
        return concept
    logger.warning("MIF: preserved fields of memory %r do not validate; parked in extensions", memory.get("id"))
    meta = {k: v for k, v in _coerce_meta(memory.get("metadata")).items() if k != ENVELOPE_KEY}
    concept = memory_to_concept({**memory, "metadata": meta}, redact_vault=redact_vault, context=context, mode=mode)
    if not (is_vault_designated(memory) and redact_vault):
        fields = env.get("fields")
        if isinstance(fields, dict) and fields.get("citations"):
            # Keep a valid citation list editable even when another field
            # needs to travel in the preservation envelope.
            candidate = {"citations": fields["citations"], **concept}
            if not validate_concept(candidate):
                concept = candidate
                env = {**env, "fields": {k: v for k, v in fields.items() if k != "citations"}}
        if mode == SHAREABLE:
            env = dict(env)
            _shareable_provenance(env)
            for name in ("properties", "extensions"):
                values = env.pop(name, None)
                if isinstance(values, dict):
                    env[name] = {k: v for k, v in values.items() if not str(k).startswith("mnemos:")}
        concept.setdefault("extensions", {})[UNEXPORTED_KEY] = env
    return concept


def _apply_envelope(
    concept: dict[str, Any], env: dict[str, Any], memory: dict[str, Any], *, mode: str
) -> None:
    fields = env.get("fields") if isinstance(env.get("fields"), dict) else {}
    for key in _AUTHORED_KEYS:
        if key == "documents" and key in concept and isinstance(fields.get(key), list):
            concept[key] = concept[key] + [item for item in fields[key] if item not in concept[key]]
            continue
        # The row's own citation list is newer than a preserved one.
        if key in fields and not (key == "citations" and "citations" in concept):
            concept[key] = fields[key]
    if isinstance(env.get("jsonld"), dict):
        concept.update({key: env["jsonld"][key] for key in _IMPLIED_JSONLD if key in env["jsonld"]})
    # The envelope lives in caller-writable metadata. The ``mnemos:`` properties
    # and the row-feature extensions are written by the row mapping alone, so a
    # stored envelope cannot supply them.
    if isinstance(env.get("properties"), dict):
        preserved = {key: value for key, value in env["properties"].items() if not str(key).startswith("mnemos:")}
        concept["properties"] = {**preserved, **concept["properties"]}
    if isinstance(env.get("extensions"), dict):
        preserved = {
            key: value
            for key, value in env["extensions"].items()
            if key not in _ROW_FEATURE_KEYS and (mode == FULL or not str(key).startswith("mnemos:") or key == EXTRA_KEY)
        }
        if preserved:
            concept["extensions"] = preserved

    provenance = env.get("provenance") if isinstance(env.get("provenance"), dict) else None
    if not env.get("foreign"):
        if provenance:
            concept["provenance"] = {**provenance, **concept.get("provenance", {})}
        return

    # A concept authored elsewhere: what its author wrote wins over anything
    # the row mapping would invent, unless the body was edited since import.
    concept["properties"]["mnemos:foreign"] = True
    foreign_id = foreign_concept_id({ENVELOPE_KEY: env})
    if foreign_id:
        concept["@id"] = foreign_id
    if env.get("created"):
        concept["created"] = env["created"]
    if env.get("content_sha") == _content_sha(concept["content"]):
        for key in ("modified", "summary", "embedding"):
            if key in env:
                concept[key] = env[key]
            else:
                concept.pop(key, None)
        if env.get("embedding_source_is_content") and isinstance(concept.get("embedding"), dict):
            concept["embedding"] = {**concept["embedding"], "sourceText": concept["content"]}
    else:
        concept.pop("compressedAt", None)
        concept.pop("embedding", None)
    if provenance:
        concept["provenance"] = provenance
    else:
        concept.pop("provenance", None)

    original = env.get("tags") if isinstance(env.get("tags"), list) else []
    current = concept.get("tags") or []
    untouched = current == list(dict.fromkeys(str(t) for t in original))
    default_only = (
        not original and memory.get("category") in _DEFAULT_CATEGORIES and current == [memory.get("category")]
    )
    if untouched or default_only:
        if original:
            concept["tags"] = original
        else:
            concept.pop("tags", None)
    if env.get("namespace_absent") and concept.get("namespace") == "default":
        concept.pop("namespace")


def _refers_to(relationship: Any, rel_type: str, urn: str) -> bool:
    if not isinstance(relationship, dict) or relationship.get("type") != rel_type:
        return False
    target = str(relationship.get("target") or "")
    return target == urn or target.endswith(f"/{urn.rsplit(':', 1)[-1]}.md")


def _iso_duration(days: float) -> str:
    return f"P{int(days)}D" if float(days).is_integer() else f"PT{int(days * 86400)}S"


def _entity_references(pairs: Any) -> list[dict[str, Any]]:
    """EntityReference objects for ``(name, type)`` pairs recorded in the KG."""
    out: dict[str, dict[str, Any]] = {}
    for name, kind in pairs or ():
        label = str(name or "").strip()
        kind_slug = re.sub(r"[^a-z0-9]+", "-", str(kind or "").strip().lower()).strip("-")
        if not label or not re.fullmatch(r"[a-z][a-z0-9-]*", kind_slug):
            continue
        name_slug = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")
        if not name_slug:
            name_slug = hashlib.sha256(label.encode("utf-8", "surrogatepass")).hexdigest()[:16]
        urn = f"urn:mif:entity:{kind_slug}:{name_slug}"
        out[urn] = {
            "@type": "EntityReference",
            "entity": {"@id": urn},
            "entityType": _ENTITY_TYPES.get(kind_slug, kind_slug),
            "name": label,
        }
    return [out[key] for key in sorted(out)]


def _add_derived_links(concept: dict[str, Any], links: list[dict[str, str]]) -> dict[str, Any]:
    """Append relationships and their body links as one removable insertion.

    The offset has to hold in the file as it is read back, and a file keeps
    one kind of line break, so the body is brought to that form first.
    """
    content = concept["content"].replace("\r\n", "\n").replace("\r", "\n")
    lines = "\n".join(f"- {link['type']} [{link['type']}]({link['target']})" for link in links)
    _, end = _body_relationships(content)
    if end is None:
        offset = len(content)
        text = ("\n\n" if content else "") + "## Relationships\n\n" + lines
    else:
        offset = end
        text = "\n" + lines
    concept["content"] = content[:offset] + text + content[offset:]
    concept["relationships"] = list(concept.get("relationships") or []) + links
    return {"offset": offset, "text": text}


def _apply_row_features(
    concept: dict[str, Any],
    memory: dict[str, Any],
    context: dict[str, Any],
    *,
    is_vault: bool,
    foreign: bool,
    mode: str,
) -> None:
    """Express MNEMOS supersession, lineage, time, decay and entities as MIF.

    Only recorded data is used. Everything added here is listed in
    ``extensions["mnemos:derived"]`` so import does not mistake it for content.
    A concept authored elsewhere only gains what MNEMOS itself did to it.
    """
    full = mode == FULL
    refs = context.get("refs") or concept_urn
    meta = _coerce_meta(memory.get("metadata"))
    successor = None if supersession_from_link(memory) else successor_id(memory)
    predecessors = [str(item) for item in context.get("supersedes") or ()]
    sources = [] if foreign else source_ids(memory)
    derived: dict[str, Any] = {}
    extensions: dict[str, Any] = {}

    record = meta.get("supersession") if isinstance(meta.get("supersession"), dict) else {}
    # A consolidation run also sets consolidated_into. Only the supersession
    # record says that one memory replaced another.
    replaced = bool(successor) and record.get("by") == successor
    superseded_at = None
    wanted: list[tuple[str, str]] = []
    if successor:
        if replaced:
            superseded_at = _iso(record.get("at")) or _iso(memory.get("consolidated_at"))
            wanted.append(("superseded-by", successor))
            detail: dict[str, Any] = {"at": superseded_at, "recorded": True}
            if not is_vault:
                detail["reason"] = record.get("reason")
                if full:
                    detail["by"] = successor
                    detail["actor"] = record.get("actor")
            extensions[SUPERSESSION_KEY] = detail
        else:
            wanted.append((CONSOLIDATED_INTO, successor))
            if full:
                extensions[SUPERSESSION_KEY] = {"by": successor, "at": _iso(memory.get("consolidated_at"))}

    wanted += [("supersedes", item) for item in predecessors]
    wanted += [("derived-from", item) for item in sources]
    links: list[dict[str, str]] = []
    existing = concept.get("relationships") or []
    if not isinstance(existing, list):
        # Leave malformed preserved data for export_concept to park.
        return
    for rel_type, memory_id in wanted:
        target = refs(memory_id)
        if target:
            target = _link_target(target)
        # No target: the other memory must not be named in this artifact.
        if target and not any(_refers_to(item, rel_type, target) for item in existing + links):
            links.append({"type": rel_type, "target": target})
    for edge in context.get("edges") or ():
        target = _link_target(edge["target"])
        if not any(_refers_to(item, edge["type"], target) for item in existing + links):
            links.append({**edge, "target": target})
    if links:
        derived["relationships"] = links
        derived["body"] = _add_derived_links(concept, links)

    # Validity recorded on the row is MNEMOS data whatever the concept's
    # origin; a value the concept's author wrote still wins below.
    valid = meta.get("valid_time")
    valid = valid if isinstance(valid, dict) and not is_vault else {}
    if valid:
        extensions[VALID_TIME_KEY] = valid

    temporal: dict[str, Any] = {}
    for name, key in (("validFrom", "start"), ("validUntil", "end")):
        moment = _iso(valid.get(key))
        if moment and _RFC3339_RE.fullmatch(moment):
            temporal[name] = moment
    if superseded_at:
        temporal.setdefault("validUntil", superseded_at)
    if not foreign:
        temporal["recordedAt"] = concept["created"]
        params = context.get("decay")
        if params:
            kind = str(params.get("decay_kind") or "")
            extensions[DECAY_KEY] = {
                "kind": kind,
                "halfLifeDays": float(params["half_life_days"]),
                "floor": float(params["floor"]),
            }
            # MIF has no sigmoid model; claiming another one would be wrong.
            if kind == "exponential":
                temporal["decay"] = {"model": "exponential", "halfLife": _iso_duration(params["half_life_days"])}
            elif kind == "none":
                temporal["decay"] = {"model": "none"}
    authored = concept.get("temporal")
    authored = authored if isinstance(authored, dict) else {}
    added = [key for key in temporal if key not in authored]
    if added:
        concept["temporal"] = {"@type": "TemporalMetadata", **authored, **{key: temporal[key] for key in added}}
        derived["temporal"] = added

    if not foreign:
        lineage = {key: memory.get(key) for key in _LINEAGE_FIELDS if memory.get(key) not in (None, "", "{}", "[]", [])}
        if sources:
            lineage["source_memory_ids"] = sources
        if lineage and full:
            extensions[LINEAGE_KEY] = lineage

        prov: dict[str, Any] = {}
        derived_from = [target for target in (refs(item) for item in sources) if target]
        if derived_from:
            prov["wasDerivedFrom"] = derived_from
        if full and memory.get("morpheus_run_id"):
            prov["wasGeneratedBy"] = f"urn:mif:activity:morpheus-run-{memory['morpheus_run_id']}"
        if full and memory.get("source_agent"):
            prov["wasAttributedTo"] = "urn:mif:agent:" + quote(str(memory["source_agent"]), safe="")
        if memory.get("prov_kind") == "morpheus_local":
            prov["sourceType"] = "system_generated"
        current = concept.get("provenance") or {}
        added = [key for key in prov if key not in current]
        if added:
            concept["provenance"] = {"@type": "Provenance", **current, **{key: prov[key] for key in added}}
            derived["provenance"] = added

    # The model of the vector stored here is named for any concept, imported
    # ones included: it describes this store, not the concept's authorship.
    vector = memory.get("embedding")
    if isinstance(vector, (list, tuple)) and vector and not is_vault:
        if foreign and isinstance(concept.get("embedding"), dict):
            derived["authored_embedding"] = concept["embedding"]
        # The model is named only when a record written with this exact
        # vector says which one produced it. Older rows state the
        # dimensions alone.
        known = context.get("embedding_identity") or {}
        reference: dict[str, Any] = {"@type": "EmbeddingReference"}
        if isinstance(known.get("model"), str) and known["model"]:
            reference["model"] = known["model"]
            if isinstance(known.get("model_version"), str) and known["model_version"]:
                reference["modelVersion"] = known["model_version"]
        reference["dimensions"] = len(vector)
        if "model" in reference and isinstance(known.get("normalized"), bool):
            reference["normalized"] = known["normalized"]
        concept["embedding"] = reference
        derived["embedding"] = True

    # Entity references come from graph rows stored for this memory, so they
    # are written for any concept that has such rows and names none itself.
    entities = [] if is_vault else _entity_references(context.get("entities"))
    if entities and "entities" not in concept:
        concept["entities"] = entities
        derived["entities"] = True

    compressed_at = _iso(context.get("compressed_at"))
    if compressed_at and "compressedAt" not in concept and not is_vault:
        concept["compressedAt"] = compressed_at
        derived["compressedAt"] = True
    # The stored compressed text is the summary of a compressed memory. The
    # row itself travels in the compression sidecar, so this is derived.
    compressed_summary = context.get("compressed_summary")
    if (
        compressed_at
        and isinstance(compressed_summary, str)
        and 0 < len(compressed_summary) <= SUMMARY_MAX
        and "summary" not in concept
        and not is_vault
    ):
        concept["summary"] = compressed_summary
        derived["summary"] = True

    if derived:
        # An imported concept may record a generated body section already.
        prior = (concept.get("extensions") or {}).get(DERIVED_KEY)
        if isinstance(prior, dict):
            derived = {**prior, **derived}
        extensions[DERIVED_KEY] = derived
    if extensions:
        concept["extensions"] = {**(concept.get("extensions") or {}), **extensions}


def _strip_row_features(concept: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Undo :func:`_apply_row_features`; return the concept and the MNEMOS data."""
    extensions = dict(concept.get("extensions") or {})
    keys = (SUPERSESSION_KEY, LINEAGE_KEY, VALID_TIME_KEY)
    found = {key: extensions.pop(key) for key in keys if key in extensions}
    extensions.pop(DECAY_KEY, None)
    derived = extensions.pop(DERIVED_KEY, None)
    concept = dict(concept)
    if extensions:
        concept["extensions"] = extensions
    else:
        concept.pop("extensions", None)
    if not isinstance(derived, dict):
        return concept, found

    body = derived.get("body")
    links = derived.get("relationships")
    if not isinstance(links, list):
        links = []
    content = concept.get("content") or ""
    # Reverse the projection in export order from last to first. Each
    # offset refers to the body as it was when that insertion was made.
    lead = derived.get("lead")
    if isinstance(lead, str) and lead and not lead.strip():
        content = concept["content"] = lead + content
    for insertion in (body, derived.get("mirror")):
        if not isinstance(insertion, dict):
            continue
        offset, text = insertion.get("offset"), insertion.get("text")
        if type(offset) is not int or offset < 0 or not isinstance(text, str) or not text:
            continue
        if not content.startswith(text, offset):
            if content.count(text) != 1:
                continue
            offset = content.index(text)
        content = concept["content"] = content[:offset] + content[offset + len(text) :]
    if links and isinstance(concept.get("relationships"), list):
        remaining = [item for item in concept["relationships"] if item not in links]
        if remaining:
            concept["relationships"] = remaining
        else:
            del concept["relationships"]
    for section in ("temporal", "provenance"):
        keys = derived.get(section)
        if isinstance(keys, list) and keys and isinstance(concept.get(section), dict):
            kept = {key: value for key, value in concept[section].items() if key not in keys}
            if set(kept) - {"@type"}:
                concept[section] = kept
            else:
                del concept[section]
    for key in ("embedding", "entities", "compressedAt", "summary"):
        if derived.get(key):
            concept.pop(key, None)
    authored = derived.get("authored_embedding")
    if derived.get("embedding") and isinstance(authored, dict):
        # Extension contents are outside the concept schema's field checks.
        validator = _build_validator()
        if validator.evolve(schema=validator.schema["$defs"]["EmbeddingReference"]).is_valid(authored):
            concept["embedding"] = authored
    return concept, found


def _restore_row_features(memory: dict[str, Any], found: dict[str, Any]) -> None:
    lineage = found.get(LINEAGE_KEY)
    if isinstance(lineage, dict):
        memory.update({key: lineage[key] for key in _LINEAGE_FIELDS if key in lineage})
    if isinstance(found.get(VALID_TIME_KEY), dict):
        memory.setdefault("metadata", {})["valid_time"] = found[VALID_TIME_KEY]
    record = found.get(SUPERSESSION_KEY)
    if not isinstance(record, dict):
        return
    if isinstance(record.get("by"), str):
        memory["consolidated_into"] = record["by"]
        if record.get("at"):
            memory["consolidated_at"] = record["at"]
        if record.get("recorded"):
            memory.setdefault("metadata", {})["supersession"] = {
                key: record.get(key) for key in ("by", "at", "reason", "actor")
            }


def relationship_claims(concept: dict[str, Any]) -> list[tuple[str, str, dict[str, Any]]]:
    """``(old, new, record)`` statements a concept makes about replacement.

    ``old`` and ``new`` are relationship targets or ``None`` for the concept
    itself. A shareable artifact carries supersession only as relationships, so
    import reads them here, before the derived ones are removed.
    """
    extensions = concept.get("extensions") or {}
    derived = extensions.get(DERIVED_KEY)
    generated = derived.get("relationships") if isinstance(derived, dict) else None
    if not isinstance(generated, list):
        generated = []
    detail = extensions.get(SUPERSESSION_KEY)
    detail = detail if isinstance(detail, dict) else {}
    claims = []
    for rel in concept.get("relationships") or []:
        if not isinstance(rel, dict) or not isinstance(rel.get("target"), str):
            continue
        origin = None if rel in generated else "mif-link"
        kind = rel.get("type")
        if kind in ("superseded-by", "SupersededBy"):
            record = {"at": detail.get("at"), "reason": detail.get("reason"), "from": origin}
            claims.append((None, rel["target"], record))
        elif kind == "supersedes":
            claims.append((rel["target"], None, {"from": origin}))
        elif kind == CONSOLIDATED_INTO:
            claims.append((None, rel["target"], {"consolidation": True, "from": "mif-link"}))
    return claims


def _body_lines(content: str) -> Iterable[tuple[str, int]]:
    """``(line, end)`` for every line of ``content``; ``end`` is the offset
    just past the line's text.

    Lines break where :meth:`str.splitlines` breaks them (a form feed or a
    Unicode line separator as well as a newline), because that is how the
    official MIF validator reads a body.
    """
    offset = 0
    for raw in content.splitlines(keepends=True):
        text = raw[:-2] if raw.endswith("\r\n") else raw[:-1] if raw.splitlines() != [raw] else raw
        yield text, offset + len(text)
        offset += len(raw)


def _body_relationships(content: str) -> tuple[list[tuple[str, str]], int | None]:
    """``(type, target)`` pairs under ``## Relationships`` and the offset just
    past the last line that belongs to such a section."""
    pairs: list[tuple[str, str]] = []
    end: int | None = None
    inside = False
    for line, line_end in _body_lines(content):
        stripped = line.strip()
        if stripped.startswith("## "):
            inside = stripped[3:].strip().lower() == "relationships"
            if inside:
                end = line_end
            continue
        if inside:
            match = _REL_LINE_RE.match(stripped)
            if match:
                pairs.append((match.group(1), match.group(2)))
                end = line_end
    return pairs, end


_LINE_SEPARATOR = r"\n\r\v\f\x1c-\x1e\x85\u2028\u2029"


def _link_target(target: str) -> str:
    """Percent-encode what the MIF body-link grammar cannot carry.

    Frontmatter and body must hold the same string, so both get this form. Only
    a ``)`` (with its ``(``, to stay balanced) or a line break forces a change;
    any other target stays exactly as authored.
    """
    parens = "()" if ")" in target else ""
    return re.sub(f"[{parens}{_LINE_SEPARATOR}]", lambda m: quote(m.group(), safe=""), target)


def relationships_mirrored(concept: dict[str, Any]) -> bool:
    """Whether all frontmatter relationships have matching body links."""
    relationships = concept.get("relationships", [])
    if not isinstance(relationships, list) or not all(
        isinstance(rel, dict) and isinstance(rel.get("type"), str) and isinstance(rel.get("target"), str)
        for rel in relationships
    ):
        return False
    pairs, _ = _body_relationships(concept["content"])
    return Counter(pairs) == Counter((rel["type"], rel["target"]) for rel in relationships)


def _sync_relationships(concept: dict[str, Any]) -> None:
    """Make ``relationships`` and the body ``## Relationships`` links agree."""
    content = concept["content"]
    rels = concept.get("relationships")
    if not (rels is None or isinstance(rels, list)):
        return
    pairs, end = _body_relationships(content)
    unmatched = Counter(pairs)
    synced: list[Any] = []
    missing: list[str] = []
    for rel in rels or []:
        if isinstance(rel, dict) and isinstance(rel.get("type"), str) and isinstance(rel.get("target"), str):
            target = _link_target(rel["target"])
            if target != rel["target"]:
                rel = {**rel, "target": target}
            key = (rel["type"], target)
            if unmatched[key] > 0:
                unmatched[key] -= 1
            else:
                label = re.sub(r"[\[\]]", "", target.rstrip("/").rsplit("/", 1)[-1].removesuffix(".md"))
                missing.append(f"- {rel['type']} [{label or 'related'}]({target})")
        synced.append(rel)
    synced.extend({"type": rel_type, "target": target} for rel_type, target in unmatched.elements())
    if synced:
        concept["relationships"] = synced
    if missing:
        # One kind of line break, so the offset holds in the file read back.
        content = content.replace("\r\n", "\n").replace("\r", "\n")
        _, end = _body_relationships(content)
        if end is None:
            offset = len(content)
            text = ("\n\n" if content else "") + "## Relationships\n\n" + "\n".join(missing)
        else:
            offset, text = end, "\n" + "\n".join(missing)
        concept["content"] = content[:offset] + text + content[offset:]
        extensions = dict(concept.get("extensions") or {})
        derived = extensions.get(DERIVED_KEY)
        derived = dict(derived) if isinstance(derived, dict) else {}
        derived["mirror"] = {"offset": offset, "text": text}
        extensions[DERIVED_KEY] = derived
        concept["extensions"] = extensions


def _limit_summary(concept: dict[str, Any]) -> None:
    summary = concept.get("summary")
    if isinstance(summary, str) and len(summary) > SUMMARY_MAX:
        concept["summary"] = summary[:SUMMARY_MAX]
        concept.setdefault("extensions", {})[SUMMARY_FULL_KEY] = summary


def _document_reference(origin: dict[str, Any], mode: str) -> dict[str, Any] | None:
    """``documents[]`` entry for a memory's recorded origin."""
    kind, ref = origin.get("kind"), str(origin.get("ref") or "")
    if not ref or kind not in ("url", "document", "tool", "conversation"):
        return None
    if kind == "conversation" and mode != FULL:
        return None
    reference: dict[str, Any] = {"@type": "DocumentReference"}
    if kind == "tool":
        reference["id"] = "urn:mnemos:tool:" + quote(ref, safe="")
        reference["documentType"] = "mnemos:tool-output"
    elif kind == "conversation":
        reference["id"] = "urn:mnemos:conversation:" + quote(ref, safe="")
        reference["documentType"] = "transcript"
    elif re.fullmatch(r"[a-z][a-z0-9+.-]*://\S+", ref, re.IGNORECASE) and uri_parts_ok(ref):
        reference["url"] = ref
    else:
        reference["id"] = ref
    if origin.get("title"):
        reference["title"] = str(origin["title"])
    retrieved = _iso(origin.get("retrieved_at"))
    if retrieved and _RFC3339_RE.fullmatch(retrieved):
        reference["retrievedAt"] = retrieved
    return reference


def _derive_concept(
    memory: dict[str, Any], *, redact_vault: bool, context: dict[str, Any], mode: str
) -> dict[str, Any]:
    """The concept a row's own columns describe (no preserved fields)."""
    mem_id = memory["id"]
    namespace = memory.get("namespace") or "default"
    is_vault = is_vault_designated(memory) and redact_vault
    meta = _coerce_meta(memory.get("metadata"))

    content = VAULT_REDACTED_BODY if is_vault else (memory.get("content") or "")

    concept: dict[str, Any] = {
        "@context": MIF_CONTEXT_URI,
        "@type": MIF_TYPE,
        "@id": f"urn:mif:{mnemos_id_to_uuid(mem_id)}",
        "conceptType": resolve_mif_type(memory),
        "content": content,
        "created": _iso(memory.get("created")) or _iso(datetime.now(timezone.utc)),
    }

    modified = _iso(memory.get("updated"))
    if modified:
        concept["modified"] = modified
    safe_namespace = namespace_slug(str(namespace))
    concept["namespace"] = safe_namespace

    # MNEMOS taxonomy → tags (category/subcategory are topical, distinct from
    # the ontological conceptType). Also kept verbatim under properties.mnemos.
    tags = [t for t in (memory.get("category"), memory.get("subcategory")) if t]
    extra_tags = meta.get("tags")
    if isinstance(extra_tags, list):
        tags.extend(str(t) for t in extra_tags)
    memory_tags = [] if is_vault else [str(t) for t in context.get("tags") or ()]
    tags.extend(memory_tags)
    if tags:
        concept["tags"] = list(dict.fromkeys(tags))  # de-dupe, keep order

    # Provenance (#85 layer): MNEMOS source_* + quality_rating → MIF Provenance.
    prov: dict[str, Any] = {"@type": "Provenance"}
    if memory.get("source_agent"):
        prov["agent"] = str(memory["source_agent"])
    src = memory.get("source") or meta.get("source")
    if isinstance(src, str) and src.strip().lower() in _SOURCE_TYPE_MAP:
        # Free text outside the vocabulary is omitted rather than guessed.
        prov["sourceType"] = _SOURCE_TYPE_MAP[src.strip().lower()]
    if is_vault:
        prov["sourceRef"] = VAULT_REDACTED_REF
    elif memory.get("source_session") and mode == FULL:
        prov["sourceRef"] = str(memory["source_session"])
    if len(prov) > 1:  # more than just @type
        concept["provenance"] = prov

    # Embedding metadata (never the raw vector here; vault omits sourceText).
    if memory.get("embedding_model") or memory.get("embedding_dim"):
        emb: dict[str, Any] = {"@type": "EmbeddingReference"}
        if memory.get("embedding_model"):
            emb["model"] = str(memory["embedding_model"])
        if memory.get("embedding_dim"):
            emb["dimensions"] = int(memory["embedding_dim"])
        if not is_vault:
            emb["sourceText"] = memory.get("content") or ""
        concept["embedding"] = emb

    # Level 3 compression: MNEMOS compressed_content → summary (not for vault).
    if not is_vault and memory.get("compressed_content"):
        concept["summary"] = str(memory["compressed_content"])

    # MNEMOS-native fields with no MIF home → properties (a flat scalar map per
    # the MIF schema), namespaced under a `mnemos:` key prefix. Lossless and
    # schema-valid (values are string/number/boolean only). Oracle's NUMBER and
    # Db2's DECIMAL columns reach this mapper as decimal.Decimal on the engines
    # whose drivers return them; the MIF property channel accepts only
    # string/number/boolean, so an integral Decimal is normalized to int here
    # and a fractional one is refused (the concept stays valid without it)
    # rather than serialized as a value the schema rejects.
    # A shareable concept carries no row id, ownership or access fields; its
    # @id is enough to recognize it again.
    props: dict[str, Any] = {"mnemos:id": mem_id} if mode == FULL else {}
    if mode == FULL and memory.get("content") == f"ARCHIVED:{mem_id}":
        from mnemos.domain.portability.archives import holds_only_placeholder

        if not holds_only_placeholder(memory, mem_id):
            props["mnemos:archive_state"] = "live"
    if safe_namespace != str(namespace):
        props["mnemos:namespace"] = str(namespace)
    keys = ["category", "subcategory"]
    if not is_vault:
        keys += ["source_provider", "source_model"]
    if mode == FULL:
        keys += ["owner_id", "group_id", "permission_mode", "quality_rating"]
    for key in keys:
        if memory.get(key) is not None:
            props[f"mnemos:{key}"] = _mif_scalar(memory[key], f"mnemos:{key}")
    if is_vault:
        props["mnemos:redacted"] = True
    if namespace != VAULT_NAMESPACE and is_vault_designated(memory):
        # The namespace does not say it, so the concept does.
        props[_VAULTED_PROPERTY] = True
    # Preserve only a valid origin through the MIF property channel. Foreign
    # or malformed metadata stays out of the first-class MIF carrier.
    from mnemos.domain.memory_origin import validate_origin

    try:
        origin_block = validate_origin(meta.get("origin"))
    except Exception:
        origin_block = None
    if origin_block is not None and mode != FULL:
        origin_block = {key: value for key, value in origin_block.items() if key != "content_hash"}
        if origin_block.get("kind") == "conversation":
            origin_block = None
    if origin_block is not None and not is_vault:
        props["mnemos:origin"] = json.dumps(origin_block, separators=(",", ":"))
        reference = _document_reference(origin_block, mode)
        if reference is not None:
            concept["documents"] = [reference]
    concept["properties"] = props

    # Citations recorded on the row (reserved metadata key ``citations``).
    # Only entries that carry every required field are written; none is
    # built from the origin block or from any other data.
    if not is_vault:
        from mnemos.domain.memory_citations import extract_citations

        citations = extract_citations(meta)
        if citations:
            concept["citations"] = citations

    return concept


class VaultCitationError(ValueError):
    """An unredacted vault concept needs citations the native store can hold."""

    def __init__(self) -> None:
        super().__init__(
            "The vault concept has citations that cannot be stored. Revise its citation list "
            "to fit the native citation limits before restoring the vault."
        )


def concept_to_memory(concept: dict[str, Any]) -> dict[str, Any]:
    """Reverse of :func:`memory_to_concept` — a MNEMOS memory row from a MIF
    concept. The original MNEMOS id (and category/subcategory) come from
    ``properties`` (``mnemos:`` keys) when present; otherwise the concept is
    treated as a foreign import and a fresh ``mem_…`` id is left for the caller
    to assign. MIF fields without a column are kept in ``metadata.mif``."""
    concept, found = _strip_row_features(concept)
    props = concept.get("properties") or {}
    extensions = concept.get("extensions") or {}
    namespace = concept.get("namespace") or "default"
    original_namespace = props.get("mnemos:namespace")
    if isinstance(original_namespace, str) and namespace_slug(original_namespace) == namespace:
        namespace = original_namespace
    memory: dict[str, Any] = {
        "content": concept.get("content") or "",
        "mif_type": concept.get("conceptType"),
        "namespace": namespace,
        "created": concept.get("created"),
        "updated": concept.get("modified") or concept.get("created"),
    }
    if props.get("mnemos:id"):
        memory["id"] = props["mnemos:id"]
    if props.get("mnemos:archive_state") == "live":
        memory["archive_state"] = "live"
    for key in (
        "category",
        "subcategory",
        "owner_id",
        "group_id",
        "permission_mode",
        "quality_rating",
        "source_provider",
        "source_model",
    ):
        if props.get(f"mnemos:{key}") is not None:
            memory[key] = props[f"mnemos:{key}"]
    confidence = (concept.get("provenance") or {}).get("confidence")
    if (
        props.get("mnemos:id")
        and props.get("mnemos:foreign") is not True
        and "quality_rating" not in memory
        and isinstance(confidence, (int, float))
        and not isinstance(confidence, bool)
        and 0 <= confidence <= 1
    ):
        # Earlier releases carried the rating here only. An ordinary import
        # drops the rating again; it is this store's own on a restore.
        memory["quality_rating"] = round(confidence * 100)
    # Restore only a validated origin from the MIF property channel. A
    # malformed carrier is not accepted into memory metadata.
    origin_json = props.get("mnemos:origin")
    if isinstance(origin_json, str):
        from mnemos.domain.memory_origin import validate_origin

        try:
            origin_data = loads_strict(origin_json, label="mnemos:origin")
            validated_origin = validate_origin(origin_data)
        except (TypeError, ValueError):
            logger.warning("MIF: omitted an invalid mnemos:origin property")
        else:
            if validated_origin is not None:
                memory.setdefault("metadata", {})["origin"] = validated_origin
    # Fall back to tags for category when the mnemos extension is absent
    # (foreign concept import).
    if "category" not in memory and concept.get("tags"):
        memory["category"] = concept["tags"][0]
    concept_type = memory["mif_type"]
    if isinstance(concept_type, str) and concept_type in _VALID_TYPES:
        memory.setdefault("metadata", {})["mif_type"] = concept_type
    taxonomy = (memory.get("category"), memory.get("subcategory"))
    tags = [tag for tag in concept.get("tags") or [] if tag not in taxonomy]
    if tags:
        memory.setdefault("metadata", {})["tags"] = tags
    prov = concept.get("provenance") or {}
    if prov.get("agent"):
        memory["source_agent"] = prov["agent"]
    if prov.get("sourceRef") and prov["sourceRef"] != VAULT_REDACTED_REF:
        memory["source_session"] = prov["sourceRef"]
    version = prov.get("agentVersion")
    if props.get("mnemos:id") and "source_provider" not in memory and isinstance(version, str) and "/" in version:
        memory["source_provider"], memory["source_model"] = version.split("/", 1)
    emb = concept.get("embedding") or {}
    if emb.get("model"):
        memory["embedding_model"] = emb["model"]
    if emb.get("dimensions"):
        memory["embedding_dim"] = emb["dimensions"]
    summary = concept.get("summary")
    full = extensions.get(SUMMARY_FULL_KEY)
    if isinstance(full, str) and isinstance(summary, str) and full.startswith(summary):
        summary = full
    if summary:
        memory["compressed_content"] = summary
    if props.get(_VAULTED_PROPERTY) is True or props.get("mnemos:redacted") is True:
        memory.setdefault("metadata", {})[VAULTED_METADATA_KEY] = True
    if memory["namespace"] == VAULT_NAMESPACE and props.get("mnemos:redacted") is not True:
        # Written unredacted; an importer writes it only with vault consent.
        concept = _restore_citations(concept, memory)
        if concept.get("citations"):
            raise VaultCitationError()
    if memory["namespace"] != VAULT_NAMESPACE:
        concept = _restore_citations(concept, memory)
        env = _build_envelope(concept, memory, summary)
        if env is not None:
            memory.setdefault("metadata", {})[ENVELOPE_KEY] = env
    _restore_row_features(memory, found)
    # Every tag that is not the category or subcategory is a memory tag.
    memory["memory_tags"] = [str(tag) for tag in tags]
    return memory


def _restore_citations(concept: dict[str, Any], memory: dict[str, Any]) -> dict[str, Any]:
    """Move a concept's citations into ``metadata.citations`` when they can live there.

    That is the case when the list is exactly what the citation validator
    would store, so writing it back on export gives the same entries. Any
    other list stays with the preserved fields and is written back verbatim.
    Returns the concept without the citations it moved.
    """
    from mnemos.domain.memory_citations import (
        CITATIONS_METADATA_KEY,
        CitationValidationError,
        validate_citations,
    )

    authored = concept.get("citations")
    if not isinstance(authored, list) or not authored:
        return concept
    try:
        stored = validate_citations(authored)
    except CitationValidationError:
        return concept
    if stored != authored:
        return concept
    memory.setdefault("metadata", {})[CITATIONS_METADATA_KEY] = stored
    return {key: value for key, value in concept.items() if key != "citations"}


def _build_envelope(concept: dict[str, Any], memory: dict[str, Any], summary: Any) -> dict[str, Any] | None:
    props = concept.get("properties") or {}
    extensions = dict(concept.get("extensions") or {})
    extensions.pop(SUMMARY_FULL_KEY, None)
    parked = extensions.pop(UNEXPORTED_KEY, None)
    if isinstance(parked, dict) and parked.get("v") == 1:
        if concept.get("citations"):
            kept = parked.get("fields")
            fields = dict(kept) if isinstance(kept, dict) else {}
            return {**parked, "fields": {**fields, "citations": concept["citations"]}}
        return parked
    foreign = not props.get("mnemos:id") or props.get("mnemos:foreign") is True

    env: dict[str, Any] = {}
    fields = {key: concept[key] for key in _AUTHORED_KEYS if key in concept}
    # The origin block regenerates this documents[] entry.
    origin = (memory.get("metadata") or {}).get("origin")
    if origin and fields.get("documents"):
        own = _document_reference(origin, FULL)
        rest = [item for item in fields["documents"] if item != own]
        if rest:
            fields["documents"] = rest
        else:
            del fields["documents"]
    if not foreign and "relationships" in fields:
        # Links that export re-derives from the body need no preserving.
        pairs, _ = _body_relationships(concept.get("content") or "")
        plain = [
            (r.get("type"), r.get("target"))
            for r in fields["relationships"]
            if isinstance(r, dict) and set(r) == {"type", "target"}
        ]
        if len(plain) == len(fields["relationships"]) and Counter(plain) == Counter(pairs):
            del fields["relationships"]
    if fields:
        env["fields"] = fields
    jsonld = {key: concept[key] for key, implied in _IMPLIED_JSONLD.items() if concept.get(key, implied) != implied}
    if jsonld:
        env["jsonld"] = jsonld
    extra = {k: v for k, v in concept.items() if k not in _KNOWN_KEYS and not k.startswith("@")}
    if extra:
        earlier = extensions.get(EXTRA_KEY)
        extensions[EXTRA_KEY] = {**(earlier if isinstance(earlier, dict) else {}), **extra}
    own_props = {k: v for k, v in props.items() if not k.startswith("mnemos:")}
    if own_props:
        env["properties"] = own_props
    if extensions:
        env["extensions"] = extensions

    provenance = concept.get("provenance")
    if not foreign:
        if isinstance(provenance, dict):
            kept = {k: v for k, v in provenance.items() if k not in _DERIVED_PROVENANCE}
            # What the row columns cannot give back on the next export.
            if "sourceType" in provenance:
                kept["sourceType"] = provenance["sourceType"]
            if "agentVersion" in provenance and "source_provider" not in memory:
                kept["agentVersion"] = provenance["agentVersion"]
            if kept:
                env["provenance"] = kept
    else:
        content = concept.get("content") or ""
        env["foreign"] = True
        env["content_sha"] = _content_sha(content)
        env["id"] = concept["@id"]
        env["created"] = concept["created"]
        for key in ("modified", "tags"):
            if key in concept:
                env[key] = concept[key]
        if summary:
            env["summary"] = summary
        if provenance:
            env["provenance"] = provenance
        embedding = concept.get("embedding")
        if isinstance(embedding, dict):
            if embedding.get("sourceText") == content:
                embedding = {k: v for k, v in embedding.items() if k != "sourceText"}
                env["embedding_source_is_content"] = True
            env["embedding"] = embedding
        if "namespace" not in concept:
            env["namespace_absent"] = True
    return {"v": 1, **env} if env else None


#: The longest concept path a bundle or container may state.
MAX_CONCEPT_PATH_BYTES = 1024


def preferred_path(memory: dict[str, Any], concept_type: str) -> str | None:
    """The bundle path a foreign concept was imported from, if safe to reuse."""
    env = _envelope(memory.get("metadata"))
    rel = env.get("path") if env else None
    if not isinstance(rel, str) or "\\" in rel or any(ord(c) < 32 for c in rel) or _link_target(rel) != rel:
        return None
    parts = rel.split("/")
    if (
        len(parts) < 2
        or len(rel.encode("utf-8", "surrogatepass")) > MAX_CONCEPT_PATH_BYTES
        or parts[0] != concept_type
        or not parts[-1].endswith(".md")
        or parts[-1].lower() in RESERVED_FILENAMES
        or any(not p or p.startswith(".") or len(p.encode("utf-8", "surrogatepass")) > 200 for p in parts)
        or any(p.endswith(".md") for p in parts[:-1])
    ):
        return None
    return rel


# ── Markdown ↔ JSON-LD ───────────────────────────────────────────────────────
# The canonical .md is YAML frontmatter + a Markdown body. Frontmatter is
# authoritative. We map the JSON-LD keys to their frontmatter names (@id→id,
# conceptType→type, properties→extensions) and put `content` in the body.

_FRONTMATTER_FENCE = "---"
#: Bounds on one concept's frontmatter, checked before its values are built.
MAX_FRONTMATTER_CHARS = 16 * 1024 * 1024
MAX_FRONTMATTER_NODES = 250_000
MAX_FRONTMATTER_DEPTH = 100
#: Text the frontmatter holds once every alias is written out.
MAX_FRONTMATTER_BYTES = 4 * MAX_FRONTMATTER_CHARS


#: JSON-LD members a concept file leaves out when they hold these values.
_IMPLIED_JSONLD = {"@context": MIF_CONTEXT_URI, "@type": MIF_TYPE}


def concept_to_markdown(concept: dict[str, Any]) -> str:
    """Serialize a MIF JSON-LD concept to a canonical Markdown concept file."""
    fm: dict[str, Any] = {
        "id": _strip_urn(concept["@id"]),
        "type": concept["conceptType"],
        "created": concept["created"],
    }
    # The JSON-LD context and type are implied; one that adds to them is kept.
    for key, implied in _IMPLIED_JSONLD.items():
        if concept.get(key, implied) != implied:
            fm[key] = concept[key]
    for key in _MARKDOWN_KEYS:
        if key in concept and concept[key] not in (None, [], {}):
            fm[key] = concept[key]
    for key, value in concept.items():
        if key not in _KNOWN_KEYS and not key.startswith("@"):
            fm[key] = value

    yaml_block = yaml.safe_dump(fm, sort_keys=False, allow_unicode=True, default_flow_style=False).rstrip()
    if "\x85" in yaml_block:
        # YAML treats a literal next-line character as a normalized line break.
        yaml_block = yaml.safe_dump(fm, sort_keys=False, allow_unicode=False, default_flow_style=False).rstrip()
    body = concept.get("content") or ""
    return f"{_FRONTMATTER_FENCE}\n{yaml_block}\n{_FRONTMATTER_FENCE}\n\n{body}\n"


def _stringify(value: Any) -> Any:
    """Turn YAML's native datetime/date values (and non-string keys) into the
    JSON forms the schema validates, as the official converter does."""
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _stringify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_stringify(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("MIF frontmatter carries a non-finite number")
    return value


def markdown_to_concept(md: str) -> dict[str, Any]:
    """Parse a canonical Markdown concept file back to a MIF JSON-LD concept
    (the exact inverse of :func:`concept_to_markdown`)."""
    fm, body = _split_frontmatter(md)
    fm = _stringify(fm)
    concept_type = fm.get("type") or fm.get("memoryType")
    missing = [k for k, v in (("id", fm.get("id")), ("type", concept_type), ("created", fm.get("created"))) if not v]
    if missing:
        raise ValueError(f"MIF frontmatter is missing required field(s): {', '.join(missing)}")
    concept: dict[str, Any] = {
        # Only an absent member takes the implied value; a stated one, empty
        # or not, is validated as written.
        **{key: fm[key] if key in fm else implied for key, implied in _IMPLIED_JSONLD.items()},
        "@id": str(fm["id"]) if str(fm["id"]).startswith("urn:") else f"urn:mif:{fm['id']}",
        "conceptType": concept_type,
        "content": body,
        "created": fm["created"],
    }
    for key, value in fm.items():
        if key in ("id", "type", "created", "content", "conceptType") or key.startswith("@"):
            continue
        if key in _MARKDOWN_KEYS and value in (None, [], {}):
            continue
        concept[key] = value
    for key in ("created", "modified"):
        value = concept.get(key)
        if isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\d", value):
            concept[key] = f"{value}T00:00:00Z"
    return normalize_legacy_properties(concept)


def normalize_legacy_properties(concept: dict[str, Any]) -> dict[str, Any]:
    """Read legacy MNEMOS properties with the same precedence as Markdown."""
    extensions = concept.get("extensions")
    if isinstance(extensions, dict) and "mnemos:id" in extensions and concept.get("properties") in (None, [], {}):
        kept = _ROW_FEATURE_KEYS | {EXTRA_KEY}
        concept["properties"] = {k: v for k, v in extensions.items() if k.startswith("mnemos:") and k not in kept}
        rest = {k: v for k, v in extensions.items() if k not in concept["properties"]}
        if rest:
            concept["extensions"] = rest
        else:
            del concept["extensions"]
    return concept


def _strip_urn(value: str) -> str:
    return value[len("urn:mif:") :] if value.startswith("urn:mif:") else value


class _FrontmatterLoader(yaml.SafeLoader):
    """``SafeLoader`` with bounds on nesting, size and alias expansion.

    Aliases are ordinary in a written concept (a relationship listed twice is
    one YAML node), so they are allowed, but what they expand to is counted
    before any value is built, and a node that contains itself is refused.
    """

    def __init__(self, stream: Any) -> None:
        super().__init__(stream)
        # The operator's per-record bound applies to what aliases expand to.
        bounds = import_limits()
        self._max_text = min(MAX_FRONTMATTER_BYTES, bounds.record_bytes)
        self._max_depth = min(MAX_FRONTMATTER_DEPTH, bounds.depth)
        self._open_nodes = 0
        self._node_count = 0

    def compose_node(self, parent: Any, index: Any) -> Any:
        self._node_count += 1
        if self._node_count > MAX_FRONTMATTER_NODES:
            raise ValueError(f"MIF frontmatter holds more than {MAX_FRONTMATTER_NODES} values")
        self._open_nodes += 1
        if self._open_nodes > self._max_depth:
            raise ValueError(f"MIF frontmatter is nested deeper than {self._max_depth} levels")
        try:
            return super().compose_node(parent, index)
        finally:
            self._open_nodes -= 1

    def get_single_data(self) -> Any:
        node = self.get_single_node()
        if node is None:
            return None
        self._measure(node, {}, set())
        return self.construct_document(node)

    def construct_mapping(self, node: Any, deep: bool = False) -> dict[str, Any]:
        """Require one value per key in the resulting JSON object."""
        self.flatten_mapping(node)
        mapping: dict[str, Any] = {}
        for key_node, value_node in node.value:
            if not isinstance(key_node, yaml.ScalarNode):
                raise ValueError("MIF frontmatter requires scalar keys")
            key = str(self.construct_object(key_node, deep=deep))
            if key in mapping:
                raise ValueError("MIF frontmatter has a duplicate key")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping

    def _measure(self, node: Any, sizes: dict[int, tuple[int, int, int]], active: set[int]) -> tuple[int, int, int]:
        """``(values, depth, text bytes)`` of ``node`` with every alias written out."""
        known = sizes.get(id(node))
        if known is not None:
            return known
        if id(node) in active:
            raise ValueError("MIF frontmatter contains a value that includes itself")
        if len(active) >= self._max_depth:
            raise ValueError(f"MIF frontmatter is nested deeper than {self._max_depth} levels")
        if node.tag not in _FRONTMATTER_TAGS:
            raise ValueError("MIF frontmatter requires JSON values or timestamps")
        if isinstance(node, yaml.MappingNode):
            children = [item for pair in node.value for item in pair]
        elif isinstance(node, yaml.SequenceNode):
            children = node.value
        else:
            children = []
        total, depth, text = 1, 1, 0
        if isinstance(node, yaml.ScalarNode):
            text = len(str(node.value).encode("utf-8", "surrogatepass"))
        if children:
            active.add(id(node))
            for child in children:
                size, below, held = self._measure(child, sizes, active)
                total += size
                text += held
                depth = max(depth, below + 1)
                if total > MAX_FRONTMATTER_NODES:
                    raise ValueError(f"MIF frontmatter expands to more than {MAX_FRONTMATTER_NODES} values")
                if text > self._max_text:
                    raise ValueError(f"MIF frontmatter expands to more than {self._max_text} bytes of text")
            active.discard(id(node))
        if depth > self._max_depth:
            raise ValueError(f"MIF frontmatter is nested deeper than {self._max_depth} levels")
        sizes[id(node)] = (total, depth, text)
        return total, depth, text


_FRONTMATTER_TAGS = frozenset(
    f"tag:yaml.org,2002:{name}" for name in ("map", "seq", "str", "null", "int", "float", "bool", "timestamp", "merge")
)


def _split_frontmatter(md: str) -> tuple[dict[str, Any], str]:
    text = md.lstrip("﻿").replace("\r\n", "\n")
    if not text.startswith(_FRONTMATTER_FENCE):
        raise ValueError("MIF Markdown file must start with a YAML frontmatter fence (---)")
    rest = text[len(_FRONTMATTER_FENCE) :].lstrip("\n")
    closing = re.search(r"\n---[ \t]*(?=\n|\Z)", rest)
    if closing is None:
        raise ValueError("unterminated YAML frontmatter (missing closing ---)")
    yaml_block = rest[:closing.start()]
    if len(yaml_block) > MAX_FRONTMATTER_CHARS:
        raise ValueError(f"MIF frontmatter is longer than {MAX_FRONTMATTER_CHARS} characters")
    body = rest[closing.end():]
    # body: drop the single blank line that follows the closing fence
    if body.startswith("\n"):
        body = body[1:]
    if body.startswith("\n"):
        body = body[1:]
    # The body and what the frontmatter expands to share one record bound.
    room = import_limits().record_bytes - len(body.encode("utf-8", "surrogatepass"))

    def loader(stream: Any) -> _FrontmatterLoader:
        bounded = _FrontmatterLoader(stream)
        bounded._max_text = max(0, min(bounded._max_text, room))
        return bounded

    try:
        fm = yaml.load(yaml_block, Loader=loader) or {}  # noqa: S506 - builds a SafeLoader subclass
    except (yaml.YAMLError, OverflowError, TypeError, AttributeError, LookupError, RecursionError) as exc:
        raise ValueError("invalid MIF YAML frontmatter") from exc
    if not isinstance(fm, dict):
        raise ValueError("MIF frontmatter must be a YAML mapping")
    return fm, body.removesuffix("\n")


# ── Schema validation ────────────────────────────────────────────────────────

_VALIDATOR = None


def _build_validator():
    global _VALIDATOR
    if _VALIDATOR is not None:
        return _VALIDATOR
    from jsonschema import Draft202012Validator, FormatChecker
    from referencing import Registry, Resource

    resources = []
    for path in _SCHEMA_DIR.rglob("*.schema.json"):
        schema = json.loads(path.read_text())
        if "$id" in schema:
            resources.append((schema["$id"], Resource.from_contents(schema)))
    registry = Registry().with_resources(resources)
    root = json.loads((_SCHEMA_DIR / "mif.schema.json").read_text())
    checker = FormatChecker()
    if "date-time" not in checker.checkers:
        # jsonschema's RFC3339 dependency is optional.

        @checker.checks("date-time", raises=ValueError)
        def valid_datetime(value):
            if not isinstance(value, str):
                return True
            if not re.fullmatch(r"\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d(?:\.\d+)?(?:[Zz]|[+-]\d\d:[0-5]\d)", value):
                return False
            return datetime.fromisoformat(value.upper().replace("Z", "+00:00")).tzinfo is not None

    # Always this check, so every installation accepts the same addresses.
    @checker.checks("uri")
    def valid_uri(value):
        if not isinstance(value, str):
            return True
        return uri_parts_ok(value)

    _VALIDATOR = Draft202012Validator(root, registry=registry, format_checker=checker)
    return _VALIDATOR


def validate_concept(concept: dict[str, Any]) -> list[str]:
    """Validate a JSON-LD concept against the published MIF JSON Schema.
    Returns a list of human-readable error strings (empty == valid)."""
    validator = _build_validator()
    return [f"{'/'.join(str(p) for p in e.path) or '<root>'}: {e.message}" for e in validator.iter_errors(concept)]
