"""Memory-version DAG validation and ordering."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable, Iterable
from typing import Any, Dict, List, Optional

from mnemos.core.server_metadata import same_versioned_fields
from mnemos.domain.portability.archives import attach_archives
from mnemos.persistence.row_types import normalize_integer_row_value
from mnemos.persistence.version_snapshot import VERSIONED_COLUMNS

_VERSION_ID_NAMESPACE = uuid.UUID("5f0f1ad5-6c1c-5a43-9b0e-6b1f0c5d2a57")


def _as_version_uuid(version_id: Any) -> str:
    """``version_id`` when it is a UUID already, else a stable UUID for it."""
    text = str(version_id)
    try:
        # One spelling per id: a UUID column returns this one, so ids and the
        # references to them compare equal whatever the file used.
        return str(uuid.UUID(text))
    except ValueError:
        return str(uuid.uuid5(_VERSION_ID_NAMESPACE, text))


async def mark_omitted_heads(backend: Any, tx: Any, entries: list[dict[str, Any]], key: str) -> None:
    """Mark filtered main history without publishing the omitted version's id."""
    fetch = getattr(getattr(backend, "memory_branches", None), "omitted_main_heads", None)
    if not fetch:
        return
    exported = {str(entry[key]): "" for entry in entries}
    if not exported:
        return
    exported.update({mid: str(row["id"]) for mid, row in main_history_heads(entries, key).items()})
    omitted = await fetch(tx, exported)
    for entry in entries:
        if str(entry[key]) in omitted:
            entry["main_head_omitted"] = True


def exported_head_matches(memory: dict[str, Any], head: dict[str, Any]) -> bool:
    """Compare an exported memory and its numbered main head as restore does."""
    archive = memory.get("archive")
    if isinstance(archive, dict) and isinstance(archive.get("memory"), dict):
        return head.get("content") in (memory.get("content"), archive["memory"].get("content"))
    return same_versioned_fields(
        {name: memory.get(name) for name in VERSIONED_COLUMNS},
        {name: head.get(name) for name in VERSIONED_COLUMNS},
    )


def mark_divergent_heads(
    entries: list[dict[str, Any]], key: str, memories: dict[str, dict[str, Any]],
) -> None:
    """Declare the main segment needed to restore the exported live state."""
    divergent = {
        mid for mid, head in main_history_heads(entries, key).items()
        if mid in memories and not exported_head_matches(memories[mid], head)
    }
    for entry in entries:
        if str(entry[key]) in divergent:
            entry["main_head_omitted"] = True


async def mark_current_head_cuts(
    backend: Any, tx: Any, entries: list[dict[str, Any]], *,
    project_memory: Callable[[dict[str, Any]], dict[str, Any]],
    exported_memories: dict[str, dict[str, Any]] | None = None,
) -> None:
    """Check the head and live image in the same MPF read transaction."""
    await mark_omitted_heads(backend, tx, entries, "record_id")
    if exported_memories is not None:
        mark_divergent_heads(entries, "record_id", exported_memories)
        return
    fetch_memory = getattr(backend.memories, "fetch_memory_by_id", None)
    if fetch_memory is None:
        return
    memories = {}
    for mid, head in main_history_heads(entries, "record_id").items():
        if not head.get("main_head_omitted"):
            memory = await fetch_memory(tx, mid)
            if memory is not None:
                memories[mid] = {**dict(memory), "id": mid}
    await attach_archives(backend, tx, memories.values())
    for mid, memory in memories.items():
        memories[mid] = project_memory(memory)
    mark_divergent_heads(entries, "record_id", memories)


def main_history_heads(entries: Iterable[dict[str, Any]], key: str) -> dict[str, dict[str, Any]]:
    """The last numbered main snapshot carried for each memory."""
    heads: dict[str, dict[str, Any]] = {}
    for entry in entries:
        if not entry.get(key) or not entry.get("id") or (entry.get("branch") or "main") != "main":
            continue
        try:
            number = normalize_integer_row_value("version_num", entry.get("version_num", 1))
        except ValueError:
            continue  # The version phase reports each invalid entry.
        rid = str(entry[key])
        if isinstance(number, int) and (rid not in heads or number > heads[rid]["version_num"]):
            heads[rid] = {**entry, "version_num": number}
    return heads


def snapshot_after_cut(rid: str, head: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    """Start a main segment after retained history, with a stable id for repeat restores."""
    commit = hashlib.sha256(json.dumps(["main", rid, head["id"], row["content"]]).encode()).hexdigest()
    fields = (
        "content", "verbatim_content", "category", "subcategory", "metadata", "permission_mode",
        "owner_id", "namespace", "group_id", "source_model", "source_provider", "source_agent", "source_session",
    )
    return {
        "id": _as_version_uuid(commit),
        "commit_hash": commit,
        "branch": "main",
        "version_num": head["version_num"] + 1,
        "snapshot_at": row.get("updated"),
        "change_type": "create",
        **{key: row.get(key) for key in fields},
    }


async def branch_head_ids(backend: Any, tx: Any, memory_id: str) -> set[str]:
    """The newest version of every branch history the store holds for a memory."""
    rows = await backend.memory_branches.fetch_memory_branch_heads(tx, [memory_id])
    return {str(row["head_version_id"]) for row in rows}


async def group_first_version(backend: Any, tx: Any, memory_id: str, group_id: str, *, before: set[str]) -> None:
    """Give the snapshot an insert just recorded its memory's group.

    ``before`` is :func:`branch_head_ids` from ahead of the insert. A store can
    keep the history of an earlier memory under the same id; those versions
    have their own group and are left as they are.
    """
    for version_id in await branch_head_ids(backend, tx, memory_id) - before:
        await backend.memory_versions.restore_memory_version_group(tx, version_id=version_id, group_id=group_id)


async def live_version_parents(backend: Any, tx: Any, version_ids: List[str]) -> Dict[str, Optional[str]]:
    """``{version id: memory id}`` for the versions that exist and are not deleted."""
    lookup = getattr(backend.memories, "fetch_current_dependent_rows", None)
    if lookup is None or not version_ids:
        return {}
    return await lookup(
        tx,
        surface="memory_versions",
        row_ids=version_ids,
        effective_owner=None,
        effective_ns=None,
        include_secrets=True,
    )


async def _descends_from(backend: Any, tx: Any, version_id: str, ancestor: str) -> bool:
    pending, seen = [version_id], set()
    while pending:
        current = pending.pop()
        if current == ancestor:
            return True
        if current in seen:
            continue
        seen.add(current)
        row = await backend.memory_versions.fetch_memory_version_by_id(tx, current)
        if row is None:
            continue
        merged = row["merge_parents"]
        if isinstance(merged, (str, bytes)):
            merged = json.loads(merged or "[]")
        pending.extend(str(parent) for parent in (row["parent_version_id"], *(merged or ())) if parent)
    return False


async def may_set_branch_head(backend: Any, tx: Any, *, memory_id: str, name: str, head: str) -> tuple[bool, bool]:
    """``(set it, conflict)`` for a restored head of a memory that was already here.

    A branch the store lacks is created and one whose history the restored head
    continues moves forward. A branch that is already ahead stays where it is.
    A head on a history of its own stays as well and is a conflict.
    """
    current = await backend.memory_branches.lock_memory_branch_head(tx, memory_id=memory_id, name=name)
    if current is None:
        return True, False
    if current == head or await _descends_from(backend, tx, current, head):
        return False, False
    if await _descends_from(backend, tx, head, current):
        return True, False
    return False, True


def _map_version_ids_to_uuids(sidecar: List[Dict[str, Any]]) -> None:
    """Rewrite version ids and every reference to them as UUIDs, in place.

    Some engines minted ids such as ``mv_<hex>``. A store whose id columns are
    UUIDs cannot hold them, so each is replaced by a UUID derived from it. The
    mapping is a pure function of the id: parents and merge parents keep
    pointing at the right version, and restoring the same file twice finds the
    rows of the first restore.
    """
    for entry in sidecar:
        for key in ("id", "parent_version_id"):
            if entry.get(key):
                entry[key] = _as_version_uuid(entry[key])
        if entry.get("merge_parents"):
            entry["merge_parents"] = [_as_version_uuid(parent) for parent in entry["merge_parents"] if parent]


def declare_omitted_parents(entries: List[Dict[str, Any]], omitted: Optional[set] = None) -> None:
    """Record on each history entry the parents that its file does not carry.

    ``omitted`` names the versions left out; ``None`` takes every parent that
    is not one of ``entries``.
    """
    present = {str(entry.get("id")) for entry in entries}
    for entry in entries:
        parents = [entry.get("parent_version_id"), *(entry.get("merge_parents") or [])]
        cut = {
            str(parent)
            for parent in parents
            if parent and str(parent) not in present and (omitted is None or str(parent) in omitted)
        }
        if cut:
            entry["omitted_parents"] = sorted(cut.union(map(str, entry.get("omitted_parents") or ())))


def detach_omitted_parents(
    sidecar: List[Dict[str, Any]],
    *,
    carried: Dict[str, Dict[str, Any]],
    stored: Dict[str, tuple],
) -> int:
    """Start a history after a declared cut; return how many references were cut.

    A parent is dropped only when the file declares it left out, does not carry
    it, and this store has no version under that id. An undeclared missing
    parent is left for validation to refuse.
    """
    count = 0
    for entry in sidecar:
        declared: set[str] = set()
        for item in entry.get("omitted_parents") or ():
            declared.update((str(item), _as_version_uuid(item)))
        if not declared:
            continue

        def cut(parent: Any) -> bool:
            key = str(parent)
            if key not in declared or key in carried:
                return False
            return key not in stored

        parent = entry.get("parent_version_id")
        if parent and cut(parent):
            entry["parent_version_id"] = None
            count += 1
        merged = entry.get("merge_parents")
        if merged:
            kept = [item for item in merged if not cut(item)]
            count += len(merged) - len(kept)
            entry["merge_parents"] = kept
    return count


async def _validate_version_parents(
    backend,
    tx,
    parent_uuids: List[str],
    *,
    expected_record_id: str,
    effective_owner: str,
    effective_ns: Optional[str],
    in_envelope_index: Dict[str, Dict[str, Any]],
    preserve_owner: bool = True,
    require_in_envelope: bool = False,
    freshly_inserted_uuids: Optional[set] = None,
    db_truth: Optional[Dict[str, tuple]] = None,
    any_scope: bool = False,
) -> tuple:
    """Check that every parent is a version of the same memory in the same scope.

    ``any_scope`` drops the owner and namespace part, for a trusted restore of
    a new record: its history may span a change of either.
    """
    if not parent_uuids:
        return True, []

    if db_truth is None:
        rows = await backend.memory_versions.fetch_memory_versions_by_ids(tx, parent_uuids)
        db_truth = {r["id"]: (r["memory_id"], r["owner_id"], r["namespace"]) for r in rows}
    bad: List[str] = []
    for p in parent_uuids:
        if require_in_envelope:
            if freshly_inserted_uuids is None or p not in freshly_inserted_uuids:
                bad.append(p)
                continue
        if p in db_truth:
            mem_id, owner, ns = db_truth[p]
            if mem_id != expected_record_id or (not any_scope and (owner != effective_owner or ns != effective_ns)):
                bad.append(p)
            continue
        if p in in_envelope_index:
            ref = in_envelope_index[p]
            ref_record = ref.get("record_id")
            same_record = ref_record == expected_record_id
            if preserve_owner and not any_scope:
                ref_owner = ref.get("owner_id")
                ref_ns = ref.get("namespace")
                same_owner = (ref_owner is None) or (ref_owner == effective_owner)
                same_ns = (ref_ns is None) or (ref_ns == effective_ns)
            else:
                same_owner = True
                same_ns = True
            if not (same_record and same_owner and same_ns):
                bad.append(p)
            continue
        bad.append(p)
    return (not bad), bad


def _topo_sort_versions(sidecar: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    if not sidecar:
        return []

    by_id: Dict[str, Dict[str, Any]] = {}
    no_id: List[Dict[str, Any]] = []
    # Reject duplicate memory-version IDs before sorting. Silently
    # letting the later entry overwrite the earlier one in `by_id`
    # (the prior bug) caused one authoritative history entry to
    # disappear before validation and from import statistics. The
    # envelope is fail-closed: the caller surfaces the conflict and
    # the operator must dedupe the sidecar before re-running.
    duplicates: List[str] = []
    for entry in sidecar:
        eid = entry.get("id")
        if eid:
            sid = str(eid)
            if sid in by_id:
                duplicates.append(sid)
                continue
            by_id[sid] = entry
        else:
            no_id.append(entry)
    if duplicates:
        raise ValueError(
            "memory_versions sidecar contains duplicate id(s): "
            + ", ".join(sorted(set(duplicates)))
            + ". Dedupe the sidecar before re-running; silent overwrite "
            "would drop an authoritative history entry."
        )

    in_degree: Dict[str, int] = {eid: 0 for eid in by_id}
    children: Dict[str, List[str]] = {eid: [] for eid in by_id}
    for eid, entry in by_id.items():
        parents: List[str] = []
        pv = entry.get("parent_version_id")
        if pv:
            parents.append(str(pv))
        for mp in entry.get("merge_parents") or []:
            if mp:
                parents.append(str(mp))
        for p in parents:
            if p in by_id:
                in_degree[eid] += 1
                children[p].append(eid)

    def _key(eid: str) -> tuple:
        e = by_id[eid]
        return (int(e.get("version_num") or 0), eid)

    ready = sorted([eid for eid, d in in_degree.items() if d == 0], key=_key)
    out: List[Dict[str, Any]] = []
    while ready:
        eid = ready.pop(0)
        out.append(by_id[eid])
        for child in children[eid]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                k = _key(child)
                lo, hi = 0, len(ready)
                while lo < hi:
                    mid = (lo + hi) // 2
                    if _key(ready[mid]) < k:
                        lo = mid + 1
                    else:
                        hi = mid
                ready.insert(lo, child)

    if len(out) < len(by_id):
        leftover = sorted([eid for eid in by_id if by_id[eid] not in out], key=_key)
        out.extend(by_id[eid] for eid in leftover)

    return out + no_id
