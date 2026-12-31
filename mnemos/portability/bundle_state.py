"""MNEMOS state a CHARON bundle carries around its MIF concept files.

Export helpers gather what a concept needs from the store (tags, graph edges,
decay policy, supersession); import helpers turn what an artifact says back into
rows. All persistence goes through the backend's repositories.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from mnemos.domain.portability.serializers import finite_confidence
from mnemos.persistence.memory_references import deletion_source_entries
from mnemos.portability import mif

SHAREABLE, FULL = mif.SHAREABLE, mif.FULL

#: Sidecar columns that name people, grants or sessions.
_PRIVATE_COLUMNS = ("owner_id", "group_id", "permission_mode", "source_session", "snapshot_by", "created_by")

_PREDICATES = {
    "relates-to": "relates-to",
    "conflicts-with": "conflicts-with",
    "contradicts": "conflicts-with",
    "part-of": "part-of",
    "implements": "implements",
    "uses": "uses",
    "mentioned-in": "mentioned-in",
}


#: The ids this store generates for memory rows, as a graph row's text columns may hold them.
_ROW_ID_RE = re.compile(
    r"mem_(?:\d{10,}_[0-9a-f]{6}|mif_[0-9a-f]{32}(?:_[0-9a-f]{6,18}|_u[0-9a-f]{16}(?:[0-9a-f]{6})?)?)"
    # Ids of an ordinary MPF import and of a federation replica.
    r"|mnemos_[0-9a-f]{32}|fed:[^:]+:[\s\S]+"
)


def _slug(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(value or "").lower()).strip("-")


def _custom_type(slug: str) -> str:
    """The ``mnemos:`` relationship type for a predicate slug.

    A bundle's conformance statement declares each custom type by a PascalCase
    name, and the official validator derives the type token back from that
    name. Only a token whose words all open with a letter survives that, so a
    word that opens with a digit is joined to the word before it.
    """
    words: list[str] = []
    for word in slug.split("-"):
        if word[:1].isdigit():
            if words:
                words[-1] += word
            else:
                words.append(f"n{word}")
        else:
            words.append(word)
    return f"mnemos:{'-'.join(words)}"


def graph_context(
    triples: Iterable[Mapping[str, Any]], memory_id: str, refs: Any, is_memory: Any = None, *, public: bool = False
) -> tuple[list[dict[str, Any]], list[tuple[str, str]]]:
    """Relationship edges and entity ``(name, type)`` pairs for one memory.

    A typed subject or object that is not one of the bundle's memories is an
    entity. An edge needs an untyped object: a typed one names an entity, not
    a memory, whatever ``refs`` would make of its text.
    """
    edges: list[dict[str, Any]] = []
    entities: list[tuple[str, str]] = []
    if is_memory is None:

        def is_memory(name: str) -> bool:
            return refs(name) is not None

    def endpoint(value: Any) -> str:
        name = str(value or "")
        return name.strip() if public and not is_memory(name) else name

    for row in triples:
        subject, other = endpoint(row.get("subject")), endpoint(row.get("object"))
        for side, name in (("subject", subject), ("object", other)):
            kind = row.get(f"{side}_type")
            # A shareable bundle publishes no row id, also not as an entity
            # that names a memory outside the export.
            if name and kind and not is_memory(name) and not (public and _ROW_ID_RE.fullmatch(name)):
                entities.append((name, str(kind)))
        typed_entity = bool(row.get("object_type")) and not is_memory(other)
        target = refs(other) if other != memory_id and not typed_entity else None
        slug = _slug(row.get("predicate"))
        if target is None or subject != memory_id or not slug:
            continue
        kind = _PREDICATES.get(slug) or _custom_type(slug)
        if kind == mif.CONSOLIDATED_INTO:
            # That type records what a consolidation did to a memory; a graph
            # row that happens to use the word is not one.
            kind = f"mnemos:graph-{slug}"
        edge: dict[str, Any] = {"type": kind, "target": target}
        confidence = finite_confidence(row.get("confidence"))
        if confidence is not None and 0 <= confidence <= 1:
            edge["strength"] = confidence
        validity = {
            f"mnemos:{name}": mif._iso(row.get(column))
            for name, column in (("validFrom", "valid_from"), ("validUntil", "valid_until"))
            if row.get(column) is not None
        }
        if validity:
            edge["metadata"] = validity
        edges.append(edge)
    return edges, entities


def public_row(row: Mapping[str, Any], concept_ids: Mapping[str, str]) -> dict[str, Any]:
    """A sidecar row for a shareable bundle.

    Ownership and session columns are dropped and memory ids are replaced by the
    concept ``@id`` the bundle already publishes. A graph row that names a
    memory the bundle does not carry names it by its derived ``@id`` as well.
    Row metadata does not travel: a concept file publishes none of it, and it
    records who wrote the row and where the row came from.
    """
    out = {
        key: value
        for key, value in row.items()
        if key not in _PRIVATE_COLUMNS and key not in ("metadata", "metadata_json")
    }
    if "confidence" in out:
        out["confidence"] = finite_confidence(out["confidence"])
    for key in ("memory_id", "subject", "object"):
        value = out.get(key)
        if not isinstance(value, str):
            continue
        if value not in concept_ids:
            value = value.strip()
        if value in concept_ids:
            out[key] = concept_ids[value]
        elif _ROW_ID_RE.fullmatch(value):
            out[key] = mif.concept_urn(value)
    return out


def public_version(row: Mapping[str, Any], original: Mapping[str, Any], concept_ids) -> dict[str, Any]:
    """A shareable history snapshot; altered text is withheld, not half-emitted."""
    out = public_row(row, concept_ids)
    out.pop("commit_hash", None)
    if any(row.get(key) != original.get(key) for key in ("content", "verbatim_content")):
        out.pop("content", None)
        out.pop("verbatim_content", None)
        out["state"] = "withheld"
    return out


def json_list(value: str) -> list[Any]:
    try:
        parsed = json.loads(value)
    except ValueError:
        return [value]
    return parsed if isinstance(parsed, list) else [value]


def tombstone_record(row: Mapping[str, Any], mode: str) -> dict[str, Any]:
    """A deletion-log row as it travels. No digest of the erased content."""
    record = {
        "@type": "mnemos:Tombstone",
        "concept": mif.concept_urn(str(row["memory_id"])),
        "deletedAt": mif._iso(row.get("executed_at")),
        "mode": "erased",
    }
    if mode == FULL:
        record["mnemos:id"] = str(row["memory_id"])
        record["scope"] = {"owner": row.get("owner_id"), "namespace": row.get("namespace")}
        for name, column in (("kind", "request_kind"), ("requestedBy", "requested_by"), ("reason", "reason")):
            record[name] = row.get(column)
        record["requestedAt"] = mif._iso(row.get("requested_at"))
        source = deletion_source_entries(row.get("source"))
        if source:
            record["source"] = source
    return record


def derived_version_id(memory_id: str, version_id: str) -> str:
    return str(uuid.uuid5(mif.MNEMOS_UUID_NAMESPACE, f"version:{memory_id}:{version_id}"))


def derived_commit(memory_id: str, version_id: str) -> str:
    return hashlib.sha256(f"{memory_id}:{version_id}".encode()).hexdigest()


def resolve_replacements(
    claims: Sequence[tuple[str, str, Mapping[str, Any]]],
    rows: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, tuple[str, dict[str, Any]]], int]:
    """Which replacement statements may be applied between ``rows``.

    A statement is applied only between two memories of one namespace, when the
    artifact does not contradict itself and no cycle results. Returns
    ``{old: (new, record)}`` and the number of statements left unapplied.
    """
    wanted: dict[str, dict[str, dict[str, Any]]] = {}
    for old, new, record in claims:
        merged = wanted.setdefault(old, {}).setdefault(new, {})
        merged.update({key: value for key, value in record.items() if value is not None})
    accepted: dict[str, tuple[str, dict[str, Any]]] = {}
    refused = 0
    for old, candidates in sorted(wanted.items()):
        if len(candidates) != 1:
            refused += 1
            continue
        new, record = next(iter(candidates.items()))
        seen, step = {old}, new
        while step is not None and step not in seen:
            seen.add(step)
            row = rows.get(step)
            step = accepted[step][0] if step in accepted else (row or {}).get("consolidated_into")
        same_namespace = (
            old in rows
            and new in rows
            and (rows[old].get("namespace") or "default") == (rows[new].get("namespace") or "default")
        )
        if same_namespace and not record.get("native"):
            # A statement the memory rows do not establish themselves relates
            # one owner's memories only, however the concept marks it.
            owners = [(rows[key].get("memory") or {}).get("owner_id") for key in (old, new)]
            same_namespace = bool(owners[0]) and owners[0] == owners[1]
        if step is not None or not same_namespace:
            refused += 1
            continue
        accepted[old] = (new, record)
    return accepted, refused


def compressed_times(rows: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    out: dict[str, str] = {}
    for row in rows:
        moment = mif._iso(row.get("selected_at"))
        if moment:
            key = str(row.get("memory_id"))
            out[key] = max(moment, out.get(key, moment))
    return out


def compressed_summaries(rows: Iterable[Mapping[str, Any]], limit: int) -> dict[str, str]:
    """The stored compressed text per memory, where it fits a MIF ``summary``.

    A longer text is not cut to fit: a cut text is not what the store holds.
    It still travels whole in the compression sidecar.
    """
    newest: dict[str, tuple[str, str]] = {}
    for row in rows:
        moment = mif._iso(row.get("selected_at"))
        text = row.get("compressed_content")
        if not moment or not isinstance(text, str) or not text.strip():
            continue
        key = str(row.get("memory_id"))
        if key not in newest or moment >= newest[key][0]:
            newest[key] = (moment, text)
    return {key: text for key, (_moment, text) in newest.items() if len(text) <= limit}


def decay_for(category: Any, table: Mapping[str, Any]) -> Any:
    return table.get(str(category)) or table.get("(default)")


def json_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}
