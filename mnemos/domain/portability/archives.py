"""The archived body of a memory, as exports carry it and restores put it back.

Archiving moves a memory's text into ``memory_archive`` and leaves
``ARCHIVED:<id>`` in the live row. Such a row is complete only together with
its archive entry, so every export attaches the entry to the row under
``archive``; the MIF and MPF paths share the rules here.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from mnemos.core.transfer_redaction import ARCHIVE_FIELD
from mnemos.core.secret_detection import is_vault_designated, redact_transfer_field, with_vault_designation
from mnemos.persistence.archive_format import ARCHIVE_CONTENT_PREFIX, is_archive_stub

_REDACTED_STUB = re.compile(re.escape(ARCHIVE_CONTENT_PREFIX) + r"\[REDACTED[^\]\s]*\]")


async def attach_archives(backend: Any, tx: Any, rows: Iterable[dict[str, Any]]) -> int:
    """Attach the archive entry of every archived row; return how many lack their text.

    A row is archived when its ``archived_at`` says so, whatever text it holds
    now; a row read without that column is looked up too. One without an entry
    lacks its text when it holds the placeholder, or when its entry is one a
    restore would refuse. Call this before asking whether a row is vault data:
    an attached entry counts for its row.
    """
    archived = {
        str(row["id"]): row
        for row in rows
        if row.get("archived_at", "unread") is not None and row.get("archive_state") != "live"
    }
    found = await fetch_archives(backend, tx, list(archived))
    missing = 0
    for memory_id, row in archived.items():
        if memory_id in found:
            row[ARCHIVE_FIELD] = found[memory_id]
            try:
                read_archive(row)
            except ValueError:
                missing += 1
        elif holds_only_placeholder(row, memory_id):
            missing += 1
    return missing


#: Where an export row holds the state a trusted restore puts back.
RESTORE_STATE_FIELD = "restore_state"


async def attach_restore_state(backend: Any, tx: Any, rows: list[dict[str, Any]]) -> None:
    """Attach tags, consolidation and replica state to the rows of an export."""
    ids = [str(row["id"]) for row in rows]
    if not ids:
        return
    fetch_state = getattr(backend.memories, "fetch_restore_state", None)
    fetch_tags = getattr(backend.memories, "fetch_memory_tags", None)
    states = await fetch_state(tx, ids) if fetch_state is not None else {}
    tags = await fetch_tags(tx, ids) if fetch_tags is not None else {}
    for row in rows:
        state = dict((states or {}).get(str(row["id"])) or {})
        if (tags or {}).get(str(row["id"])):
            state["memory_tags"] = list(tags[str(row["id"])])
        if state:
            row[RESTORE_STATE_FIELD] = state


async def read_protected_memories(backend: Any, tx: Any, memory_ids: Iterable[str]) -> dict[str, tuple[Any, bool]]:
    """``{id: (row, protected)}`` for these memories as stored now.

    The one check for anything that leaves the store on the strength of
    another memory: a memory is vault data when its live row or its archive
    entry says so. One that cannot be read, or an archived one whose entry
    cannot be read, cannot be shown to be open and counts as protected.
    """
    rows: dict[str, Any] = {}
    for memory_id in sorted({str(item) for item in memory_ids}):
        row = await backend.memories.fetch_memory_by_id(tx, memory_id)
        rows[memory_id] = None if row is None else {**dict(row), "id": memory_id}
    await attach_archives(backend, tx, [row for row in rows.values() if row is not None])
    return {memory_id: (row, row is None or _is_protected(memory_id, row)) for memory_id, row in rows.items()}


async def any_protected_now(backend: Any, tx: Any, memory_ids: Iterable[str], *, require_live: bool = False) -> bool:
    """Whether current source rows rule out serving the compiled record.

    For reads of what was compiled from memories: the state recorded at
    compile time may be out of date. An id with no stored memory is left to
    that recorded state, as a record may name sources of another store.
    ``require_live`` requires current rows for a record marked for refresh.
    """
    ids = [str(item) for item in memory_ids if item]
    if not ids or getattr(getattr(backend, "memories", None), "fetch_memory_by_id", None) is None:
        return False
    checked = await read_protected_memories(backend, tx, ids)
    return any(protected for row, protected in checked.values() if require_live or row is not None)


def _is_protected(memory_id: str, row: Mapping[str, Any]) -> bool:
    if is_vault_designated(row):
        return True
    archived = row.get("archived_at") is not None or holds_only_placeholder(row, memory_id)
    return archived and ARCHIVE_FIELD not in row


async def visible_memory_ids(
    backend: Any,
    tx: Any,
    memory_ids: list[str],
    *,
    effective_owner: str | None,
    effective_ns: str | None,
    include_secrets: bool,
    category: str | None = None,
) -> set[str]:
    """Which of these memories an export under this scope may refer to.

    The repository query sees the vault namespace only; without the vault, a
    memory marked in its metadata or its archive entry is left out here.
    """
    found = set(
        await backend.memories.fetch_visible_export_memory_ids(
            tx,
            memory_ids=memory_ids,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
            include_secrets=include_secrets,
            category=category,
        )
    )
    if include_secrets or not found:
        return found
    checked = await read_protected_memories(backend, tx, found)
    return {memory_id for memory_id in found if not checked[str(memory_id)][1]}


async def fetch_archives(backend: Any, tx: Any, memory_ids: list[str]) -> dict[str, dict[str, Any]]:
    """The stored archive entries of these memories, by id."""
    fetch = getattr(backend.memories, "fetch_memory_archives", None)
    return await fetch(tx, memory_ids) if memory_ids and fetch is not None else {}


def same_archived_text(stored: Mapping[str, Any] | None, stated: Mapping[str, Any]) -> bool:
    """Whether a stored archive entry holds the text a file states for it."""
    return stored is not None and all(
        stored["memory"].get(field) == stated["memory"].get(field) for field in ("content", "verbatim_content")
    )


#: What a redacted export says about an archived memory. The ids of related
#: memories are left out: they are checked against the export's scope only
#: where the record itself states them.
_REDACTED_EXPORT_FIELDS = frozenset(
    {
        "id",
        "content",
        "verbatim_content",
        "category",
        "subcategory",
        "metadata",
        "quality_rating",
        "owner_id",
        "group_id",
        "namespace",
        "permission_mode",
        "source_model",
        "source_provider",
        "source_session",
        "source_agent",
        "triples_extracted_at",
        "recall_count",
        "last_recalled_at",
        "created",
        "updated",
    }
)


def is_unbacked_archive(row: Mapping[str, Any]) -> bool:
    """Whether an archived row holds its own text but has no archive entry.

    Such a row is exported with that text, but cannot be unarchived: a backup
    of it needs a decision from the operator. Call after ``attach_archives``.
    """
    return (
        row.get("archived_at") is not None
        and row.get(ARCHIVE_FIELD) is None
        and not is_archive_stub(row.get("id"), row.get("content"))
    )


def redact_archive(archive: Mapping[str, Any]) -> dict[str, Any]:
    """The archive entry under the redaction policy its memory's row gets."""
    from .serializers import REDACTABLE_TEXT_FIELDS, _redact_secret_strings, redact_metadata

    memory = {key: value for key, value in archive["memory"].items() if key in _REDACTED_EXPORT_FIELDS}
    for field in ("content", "verbatim_content"):
        if memory.get(field) is not None:
            memory[field] = redact_transfer_field(archive["memory"], field)
    for field in REDACTABLE_TEXT_FIELDS:
        if memory.get(field) is not None:
            memory[field] = _redact_secret_strings(memory[field])
    stored = archive["memory"].get("metadata") or archive["memory"].get("metadata_json")
    memory["metadata"] = redact_metadata(stored, source=archive["memory"]) or {}
    return {
        "archived_at": archive.get("archived_at"),
        "archived_by": _redact_secret_strings(archive.get("archived_by")),
        "memory": memory,
    }


def concept_only_row(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """``row`` as a file without archive state can hold it, or ``None``.

    For writers that have no sidecar to put an archive entry in: the archived
    text becomes the body. ``None`` when the row holds only the placeholder
    and no entry gives its text.
    """
    try:
        archive = read_archive(row)
    except ValueError:
        archive = None
    if archive is not None:
        return with_archived_body(row, archive)
    if holds_only_placeholder(row, row.get("id")):
        return None
    return dict(row)


def holds_only_placeholder(row: Mapping[str, Any], memory_id: Any) -> bool:
    """Whether a row's text is the placeholder that stands for archived text.

    A row that states it was never archived holds that text as its own. The
    content alone decides only for a row read without the archive state.
    """
    keys = row.keys()
    if ("archived_at" in keys and row["archived_at"] is None) or (
        "archive_state" in keys and row["archive_state"] == "live"
    ):
        return False
    return is_archive_stub(memory_id, row["content"] if "content" in keys else None)


def read_archive(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The archive entry a file states for ``row``, or ``None``.

    Raises ``ValueError`` for an entry that could not be put back. This is the
    one contract export, backup checks and restore share. A blank body is a
    legacy memory's own text and is kept as it is.
    """
    archive = row.get(ARCHIVE_FIELD)
    if archive is None:
        return None
    memory = archive.get("memory") if isinstance(archive, Mapping) else None
    if not isinstance(memory, Mapping) or not isinstance(memory.get("content"), str):
        raise ValueError("the archive entry holds no memory body")
    archived_at = archive.get("archived_at")
    if isinstance(archived_at, str) and archived_at:
        try:
            datetime.fromisoformat(archived_at.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("the archive entry's archived_at is not a timestamp") from exc
    if memory.get("verbatim_content") is not None and not isinstance(memory["verbatim_content"], str):
        raise ValueError("the archive entry's verbatim_content must be text")
    if memory.get("metadata") is not None and not isinstance(memory["metadata"], Mapping):
        raise ValueError("the archive entry's metadata must be an object")
    return {**archive, "memory": dict(memory)}


def with_archived_body(row: Mapping[str, Any], archive: Mapping[str, Any], *, memory_id: Any = None) -> dict[str, Any]:
    """``row`` as a live memory again: its archived text, and no archive state.

    Text written after the memory was archived is the current text and stays.
    Only the placeholder of this memory's own id is replaced; ``memory_id``
    names it when the row no longer does. A vault designation of either copy
    stays with the result.
    """
    out = {key: value for key, value in row.items() if key not in (ARCHIVE_FIELD, "archived_at")}
    memory = archive["memory"]
    metadata = with_vault_designation(row.get("metadata"), row.get("namespace"), row, memory)
    if metadata is not None:
        out["metadata"] = metadata
    own_ids = (memory_id, row.get("id"), memory.get("id"))
    content = row.get("content")
    if content and not (
        any(own is not None and is_archive_stub(own, content) for own in own_ids)
        # A redacting export may have masked the id inside the placeholder.
        or _REDACTED_STUB.fullmatch(str(content))
    ):
        return out
    out["content"] = memory["content"]
    out.pop("verbatim_content", None)
    if memory.get("verbatim_content") is not None:
        out["verbatim_content"] = memory["verbatim_content"]
    return out


__all__ = [
    "ARCHIVE_FIELD",
    "any_protected_now",
    "attach_archives",
    "concept_only_row",
    "fetch_archives",
    "is_archive_stub",
    "is_unbacked_archive",
    "read_archive",
    "read_protected_memories",
    "redact_archive",
    "same_archived_text",
    "visible_memory_ids",
    "with_archived_body",
]
