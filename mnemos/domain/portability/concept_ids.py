"""Recognize this store's own memories in a file that publishes only concept ids.

A shareable MIF bundle names a memory by its concept URN, which is derived
from the memory's id. A concept written elsewhere keeps the URN its author
gave it, and the memory made from it gets an id derived from that URN, by
whichever importer brings it in. An import resolves a URN against every one of
those forms, among the memories the importer's scope holds, its deletion log
and the replicas a federation peer withdrew, so a memory is found again under
its own id and a removed one stays removed.

The derived id is the record of a concept's identity that outlives the row:
the deletion log keeps the id, and the id names the concept without holding
anything of its content. A record that brings an id of its own is stored under
a derived id that also carries a short key of its owner and that source id.
The key depends on neither the record's text nor the concept it states, so a
deletion is recognized when a later file revises the text, states another
concept or none, and it travels wherever the deletion record does.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Iterable, Mapping
from typing import Any

from mnemos.core.ids import caller_scoped_id
from mnemos.core.secret_detection import VAULT_NAMESPACE

CONCEPT_URN_PREFIX = "urn:mif:"
_PAGE = 1000
_DERIVED_PREFIX = "mem_mif_"
_DERIVED_LENGTH = len(_DERIVED_PREFIX) + 32
_RECORD_KEY_LENGTH = 12
# The part of a recorded id that tells one text of a record from another.
_SCOPE_LENGTH = 6


def concept_urns(record_ids: Iterable[str]) -> set[str]:
    return {record_id for record_id in record_ids if record_id.startswith(CONCEPT_URN_PREFIX)}


def concept_memory_id(owner_id: str, concept_id: str) -> str:
    """The id a concept without a row id gets for this owner, in every importer.

    Deterministic, so importing the same artifact again finds the same row and
    a deletion recorded against it stays in effect.
    """
    from mnemos.portability.mif import MNEMOS_UUID_NAMESPACE

    name = "\n".join((owner_id, concept_id))
    return f"{_DERIVED_PREFIX}{uuid.uuid5(MNEMOS_UUID_NAMESPACE, name).hex}"


def source_key(owner_id: str, record_id: str) -> str:
    """A short key of one owner's record that a file brings with an id of its own.

    The same for every text and every concept the record is given, so it names
    the record for as long as the file keeps its id.
    """
    name = "\n".join(("source", owner_id, record_id))
    return hashlib.sha256(name.encode("utf-8", "surrogatepass")).hexdigest()[:_RECORD_KEY_LENGTH]


def record_key(owner_id: str, record_id: str, content: str) -> str:
    """The key a pre-release build put in the place of :func:`source_key`.

    It covered the record's text as well. Ids that carry it are still read.
    """
    text = content.replace("\r\n", "\n").strip()
    name = "\n".join((owner_id, record_id, text))
    return hashlib.sha256(name.encode("utf-8", "surrogatepass")).hexdigest()[:_RECORD_KEY_LENGTH]


def record_keys(owner_id: str, record_id: str, content: str) -> set[str]:
    """Every key an id may carry for this record: its source key and the earlier form."""
    return {source_key(owner_id, record_id), record_key(owner_id, record_id, content)}


def fresh_concept_memory_id(owner_id: str, concept_id: str, record: tuple[str, str] | None = None) -> str:
    """A new id for one more copy of a concept; it still names the concept.

    ``record`` is ``(record id, content)`` for a record with an id of its own.
    """
    key = source_key(owner_id, record[0]) if record else ""
    return f"{concept_memory_id(owner_id, concept_id)}_{key}{uuid.uuid4().hex[:6]}"


def public_memory_id(owner_id: str, concept_id: str, canonical: str | None, *, fresh: bool = False) -> str:
    """Keep both names of a published concept in the id that survives deletion."""
    from mnemos.persistence.identity_lock import concept_copy_key

    if not canonical or canonical == concept_id:
        return fresh_concept_memory_id(owner_id, concept_id) if fresh else concept_memory_id(owner_id, concept_id)
    key = concept_copy_key(concept_memory_id(owner_id, canonical))
    suffix = uuid.uuid4().hex[:6] if fresh else ""
    return f"{concept_memory_id(owner_id, concept_id)}_u{key}{suffix}"


def destination_memory_id(owner_id: str, namespace: str, concept_id: str, record_id: str, content: str) -> str:
    """The id an ordinary import keeps or derives for a record that has one.

    The id of every memory an ordinary import writes names its concept, because
    a deletion record holds nothing but the id. A record whose own id names the
    concept keeps it; any other is stored under a derived one.
    """
    if concept_id in ConceptIndex({concept_id: owner_id}).named_by(record_id):
        return record_id
    return recorded_memory_id(owner_id, namespace, concept_id, record_id, content)


def recorded_memory_id(owner_id: str, namespace: str, concept_id: str, record_id: str, content: str) -> str:
    """The id an ordinary MPF import stores a record under that brings its own id.

    Deterministic for one caller, namespace and content. It names the record's
    concept and carries the record's source key, so a deletion recorded against
    it is recognized by every later import of that concept or of that record,
    in either format.
    """
    digest = caller_scoped_id(caller_owner=owner_id, caller_namespace=namespace, envelope_id=record_id, content=content)
    scope = digest.rpartition("_")[2][:_SCOPE_LENGTH]
    return f"{concept_memory_id(owner_id, concept_id)}_{source_key(owner_id, record_id)}{scope}"


def earlier_recorded_memory_id(owner_id: str, namespace: str, concept_id: str, record_id: str, content: str) -> str:
    """The id a pre-release build stored such a record under."""
    digest = caller_scoped_id(caller_owner=owner_id, caller_namespace=namespace, envelope_id=record_id, content=content)
    scope = digest.rpartition("_")[2][:4]
    return f"{concept_memory_id(owner_id, concept_id)}_{record_key(owner_id, record_id, content)}{scope}"


def earlier_concept_memory_ids(owner_id: str, namespace: str, concept_id: str, content: str) -> set[str]:
    """The ids earlier releases of the MPF importer stored this concept under."""
    return {
        caller_scoped_id(caller_owner=owner_id, caller_namespace=scope, envelope_id=concept_id, content=content)
        for scope in {namespace, VAULT_NAMESPACE}
    }


def described_concept(record_id: str, metadata: Any) -> str:
    """The concept URN of a record that brings its own id: its author's, else the id's."""
    from mnemos.portability.mif import concept_urn, foreign_concept_id

    return foreign_concept_id(metadata) or concept_urn(record_id)


def record_aliases(owner_id: str, namespace: str, concept_id: str, record_id: str, content: str) -> set[str]:
    """The ids other importers store a record under that brings an id of its own."""
    from mnemos.portability.mif import concept_urn

    canonical = concept_urn(record_id)
    aliases = {
        concept_memory_id(owner_id, concept_id),
        concept_memory_id(owner_id, canonical),
        *(concept_memory_id(owner_id, urn) for urn in concept_urns([record_id])),
        earlier_recorded_memory_id(owner_id, namespace, concept_id, record_id, content),
        *earlier_concept_memory_ids(owner_id, namespace, concept_id, content),
        *earlier_concept_memory_ids(owner_id, namespace, record_id, content),
    }
    if canonical != concept_id:
        aliases.update(earlier_concept_memory_ids(owner_id, namespace, canonical, content))
    return aliases


class CopyIndex:
    """Resolve a derived id to the live records it describes in an export."""

    def __init__(self) -> None:
        self._ids: dict[str, set[str]] = {}

    def add(self, record_id: str, owner: str, concept: str, content: str) -> None:
        from mnemos.persistence.identity_lock import shared_identities
        from mnemos.portability.mif import concept_urn

        if record_id.startswith(_DERIVED_PREFIX):
            for key in shared_identities(record_id):
                self._ids.setdefault(key, set()).add(record_id)
        for urn in {concept, concept_urn(record_id), *concept_urns([record_id])}:
            for key in shared_identities(concept_memory_id(owner, urn)):
                self._ids.setdefault(key, set()).add(record_id)
        for key in record_keys(owner, record_id, content):
            self._ids.setdefault(f"record:{key}", set()).add(record_id)

    def originals(self, memory_id: str) -> set[str]:
        from mnemos.persistence.identity_lock import shared_identities

        found: set[str] = set()
        if memory_id.startswith(_DERIVED_PREFIX):
            for key in shared_identities(memory_id):
                found.update(self._ids.get(key, ()))
        found.discard(memory_id)
        return found


async def holds_live_memory(backend: Any, tx: Any, memory_ids: Iterable[str], *, owner_id: str) -> bool:
    """Whether one of these ids is a live memory of ``owner_id``.

    A record whose own row is still there was not removed, also when a copy of
    it was.
    """
    for memory_id in memory_ids:
        row = await backend.memories.fetch_memory_by_id(tx, memory_id)
        if row is not None and row["owner_id"] == owner_id and str(row["id"]) == memory_id:
            return True
    return False


class ConceptIndex:
    """Which of the wanted concepts a memory id names.

    ``wanted`` maps each concept URN to the owner the importer writes it for.
    ``records`` maps each of a record's :func:`record_keys` to the concept URN
    the importer has for that record. ``public_aliases`` maps published names to
    canonical concept URNs so both spellings follow the same native identity.
    """

    def __init__(
        self,
        wanted: Mapping[str, str],
        records: Mapping[str, str] | None = None,
        native: Mapping[str, str] | None = None,
        public_aliases: Mapping[str, str] | None = None,
    ) -> None:
        from mnemos.persistence.identity_lock import shared_identities
        from mnemos.portability.mif import concept_urn

        self.wanted = dict(wanted)
        self.records = dict(records or {})
        self.aliases: dict[str, set[str]] = {}
        self.public_names = set(public_aliases or ()) | set((public_aliases or {}).values())
        self.derived: dict[str, set[str]] = {}
        self.shared: dict[str, set[str]] = {}
        self._shared_owners: set[str] = set()
        for urn, owner in self.wanted.items():
            self.add_concept(owner, urn, urn)
        for urn, alias in (public_aliases or {}).items():
            if urn in self.wanted and alias != urn:
                self.aliases.setdefault(alias, set()).add(urn)
                self.add_concept(self.wanted[urn], alias, urn)
        # A fresh copy shares the prefix of its derived id, even when a
        # different importer gave the native record another concept name.
        for rid, urn in (native or {}).items():
            if urn in self.wanted:
                if rid.startswith(_DERIVED_PREFIX):
                    self._shared_owners.add(self.wanted[urn])
                    for key in shared_identities(rid):
                        self.shared.setdefault(key, set()).add(urn)
                for alias in {concept_urn(rid), *concept_urns([rid])}:
                    if alias == urn:
                        continue
                    self.aliases.setdefault(alias, set()).add(urn)
                    self.add_concept(self.wanted[urn], alias, urn)

    def add_concept(self, owner: str, name: str, urn: str) -> None:
        from mnemos.persistence.identity_lock import shared_identities

        for key in shared_identities(concept_memory_id(owner, name)):
            self.derived.setdefault(key, set()).add(urn)

    def named_by(self, memory_id: str) -> set[str]:
        from mnemos.persistence.identity_lock import concept_copy_key, shared_identities
        from mnemos.portability.mif import concept_urn

        found = set()
        canonical = concept_urn(memory_id)
        derived_form = memory_id[_DERIVED_LENGTH : _DERIVED_LENGTH + 1] in ("", "_")
        if memory_id.startswith(_DERIVED_PREFIX):
            for key in shared_identities(memory_id):
                found.update(self.shared.get(key, ()))
                if derived_form:
                    found.update(self.derived.get(key, ()))
        # Public copies can encode the canonical URN of a derived native ID.
        if self.shared:
            names = {canonical, *concept_urns([memory_id])}
            for owner in self._shared_owners:
                for name in names:
                    key = concept_copy_key(concept_memory_id(owner, name))
                    found.update(self.shared.get(f"concept:{key}", ()))
        for name in (memory_id, canonical):
            if name == memory_id and name in self.public_names:
                continue
            if name in self.wanted:
                found.add(name)
            found.update(self.aliases.get(name, ()))
        if derived_form:
            suffix = memory_id[_DERIVED_LENGTH + 1 :]
            if memory_id.startswith(_DERIVED_PREFIX) and len(suffix) >= _RECORD_KEY_LENGTH + 4:
                urn = self.records.get(suffix[:_RECORD_KEY_LENGTH])
                if urn is not None:
                    found.add(urn)
        return found


def public_deletion_index(
    names: Iterable[str], owner: str | None = None, *, scopes: Mapping[str, set[str]] | None = None
) -> ConceptIndex:
    """Look up public deletions by the concept prefix or source key in a native ID."""
    wanted = dict.fromkeys(names, owner) if owner is not None else {}
    index = ConceptIndex(wanted, records={source_key(owner, name): name for name in wanted} if owner is not None else {})
    for name, owners in (scopes or {}).items():
        for stated_owner in owners:
            index.add_concept(stated_owner, name, name)
            index.records[source_key(stated_owner, name)] = name
    return index


async def live_memories_by_urn(
    backend: Any, tx: Any, wanted: Mapping[str, str], *, owner_id: str | None,
    native: Mapping[str, str] | None = None, public_aliases: Mapping[str, str] | None = None,
    match_alias_metadata: bool = True,
) -> dict[str, list[str]]:
    """``{concept urn: memory ids}`` for the live memories of ``owner_id`` (``None``: all).

    Vaulted and archived rows count: whether a memory may be exported does not
    change which memory it is. Indexed identities are returned before
    metadata matches. An explicitly stated canonical URN identifies its row
    independently of the concept named by the row's metadata. Metadata is
    read only within one owner's rows. A caller with explicit canonical
    names can disable metadata matches for published aliases.
    """
    from mnemos.portability.mif import concept_urn, foreign_concept_id

    fetch = getattr(backend.memories, "fetch_memory_export", None)
    index = ConceptIndex(wanted, native=native, public_aliases=public_aliases)
    resolved: dict[str, list[str]] = {}
    copies: dict[str, list[str]] = {}
    cursor: tuple[Any, str] | None = None
    while fetch is not None and wanted:
        rows = list(
            await fetch(
                tx,
                effective_owner=owner_id,
                effective_ns=None,
                category=None,
                limit=_PAGE,
                offset=0,
                include_secrets=True,
                record_cursor=cursor,
            )
            or ()
        )
        for row in rows:
            memory_id = str(row["id"])
            named = index.named_by(memory_id)
            explicit = set()
            if public_aliases:
                canonical = concept_urn(memory_id)
                explicit = {urn for urn in named if public_aliases.get(urn) == canonical}
                if explicit:
                    named = explicit
                named = {
                    urn for urn in named
                    if urn not in public_aliases or row["owner_id"] == wanted[urn]
                }
            for urn in named:
                resolved.setdefault(urn, []).append(memory_id)
            if owner_id is not None and not explicit:
                stated = foreign_concept_id(dict(row).get("metadata"))
                names = set(index.aliases.get(stated, ()))
                if stated in index.wanted:
                    names.add(stated)
                if not match_alias_metadata:
                    names -= index.public_names
                for urn in names - named:
                    copies.setdefault(urn, []).append(memory_id)
        if len(rows) < _PAGE:
            break
        cursor = (rows[-1]["created"], str(rows[-1]["id"]))
    return {urn: [*resolved.get(urn, ()), *copies.get(urn, ())] for urn in {*resolved, *copies}}


async def deleted_memories_by_urn(
    backend: Any,
    tx: Any,
    wanted: Mapping[str, str],
    *,
    owner_id: str | None,
    current: bool = False,
    records: Mapping[str, str] | None = None,
    native: Mapping[str, str] | None = None,
    public_aliases: Mapping[str, str] | None = None,
    restored_copies: set[str] | None = None,
) -> dict[str, str]:
    """``{concept urn: memory id}`` for the removed memories of ``owner_id`` (``None``: all).

    Removed are the memories in the deletion log and every replica its peer
    withdrew, which leaves no entry in that log. ``current`` asks for committed
    state as of now where the store's read would show an earlier view.
    ``records`` is as for :class:`ConceptIndex`.
    """
    if not wanted:
        return {}
    index = ConceptIndex(wanted, records, native, public_aliases)
    found: dict[str, str] = {}
    for memory_id in await _logged_deletion_ids(backend, tx, owner_id=owner_id, current=current):
        if restored_copies and memory_id in restored_copies:
            continue
        for urn in index.named_by(memory_id):
            found[urn] = memory_id
    withdrawn = getattr(backend.memories, "fetch_withdrawn_replica_ids", None)
    if withdrawn is not None:
        from mnemos.portability.mif import concept_urn

        # Literal, self-named records also pass the importers' collation-aware
        # ID checks. An opaque concept can name an unknown group spelling.
        literal_concepts = {urn for memory_id, urn in (native or {}).items() if concept_urn(memory_id) == urn}
        for memory_id in await withdrawn(
            tx, current=current, require_resolved_groups=bool(public_aliases or wanted.keys() - literal_concepts),
        ):
            for urn in index.named_by(str(memory_id)):
                found.setdefault(urn, str(memory_id))
    return found


async def _logged_deletion_ids(backend: Any, tx: Any, *, owner_id: str | None, current: bool) -> list[str]:
    """Every id in the deletion log of this owner scope."""
    read = getattr(backend.memories, "fetch_deletion_log_ids", None)
    if read is not None:
        return await read(tx, owner_id=owner_id, current=current)
    fetch = getattr(backend.memories, "fetch_deletion_log_for_export", None)
    found: list[str] = []
    cursor: tuple[Any, str] | None = None
    while fetch is not None:
        rows = list(
            await fetch(
                tx,
                effective_owner=owner_id,
                effective_ns=None,
                hard_limit=_PAGE,
                cursor_executed_at=cursor[0] if cursor else None,
                cursor_id=cursor[1] if cursor else None,
                include_secrets=True,
            )
            or ()
        )
        page = rows[:_PAGE]
        found.extend(str(row["memory_id"]) for row in page)
        if len(rows) <= _PAGE:
            break
        cursor = (page[-1]["executed_at"], str(page[-1]["id"]))
    return found
