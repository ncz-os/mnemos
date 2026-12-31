"""Row-level reads and writes that export and trusted restore share.

Portable SQL used by all six backends through the repository base classes:
which exported dependent rows can still be served, and the group a memory or
a version row is stored under.

A version row records the group its memory belonged to when the snapshot was
taken. The engines fill a missing value from the live memory at insert time,
which is right for a new snapshot and wrong for a restore of a snapshot that
had no group, so a restore states the value exactly.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from typing import Any

from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import VAULT_NAMESPACE, is_vault_designated
from mnemos.persistence.base import Transaction

#: surface -> (table, key column, has a namespace column, has deleted_at)
_DEPENDENT_SURFACES: dict[str, tuple[str, str, bool, bool]] = {
    "kg_triples": ("kg_triples", "id", True, True),
    "memory_versions": ("memory_versions", "id", True, True),
    "compression_manifest": ("memory_compressed_variants", "memory_id", False, False),
}

_CHUNK = 500


def required_version_commit(memory_id: str, version_id: str) -> str:
    """Stable local commit for a version whose source omitted or withheld its hash."""
    return hashlib.sha256(f"restore\0{memory_id}\0{version_id}".encode("utf-8")).hexdigest()


def _ops(tx: Transaction) -> Any:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    return _Ops(tx, transaction_dialect(tx))


def _text_key(ops: Any, column: str) -> str:
    # PostgreSQL keys these rows by uuid; the callers hold text ids.
    return f"CAST({column} AS TEXT)" if ops.dialect == "postgres" else column


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)

#: Engines that compare a UUID key without regard to letter case.
_CASELESS_UUID_DIALECTS = frozenset({"postgres", "mysql", "mariadb"})


def _spellings(ops: Any, row_id: str) -> tuple[str, ...]:
    """The stored forms ``row_id`` may have: itself, and a UUID's lower-case form.

    Only a real UUID has a second form, and only where the engine treats both
    as one key. Any other id is an exact string.
    """
    lowered = row_id.lower()
    if lowered != row_id and ops.dialect in _CASELESS_UUID_DIALECTS and _UUID.fullmatch(row_id):
        return row_id, lowered
    return (row_id,)


def _by_requested_id(ops: Any, requested: Sequence[str], stored: Mapping[str, Any]) -> dict[str, Any]:
    """Re-key ``stored`` (by stored id) to the ids the caller asked about."""
    caseless = ops.dialect in _CASELESS_UUID_DIALECTS
    folded = {key.lower(): key for key in stored if _UUID.fullmatch(key)} if caseless else {}
    found: dict[str, Any] = {}
    for row_id in requested:
        key: str | None = row_id if row_id in stored else None
        if key is None and caseless and _UUID.fullmatch(row_id):
            key = folded.get(row_id.lower())
        if key is not None:
            found[row_id] = stored[key]
    return found


def _marks(values: Sequence[Any]) -> str:
    return ", ".join("?" for _ in values)


async def fetch_current_dependent_rows(
    tx: Transaction,
    *,
    surface: str,
    row_ids: Sequence[str],
    effective_owner: str | None,
    effective_ns: str | None,
    include_secrets: bool = False,
) -> dict[str, str | None]:
    """Which exported dependent rows still exist, undeleted, in scope.

    ``surface`` is ``kg_triples`` or ``memory_versions`` (``row_ids`` are row
    ids) or ``compression_manifest`` (``row_ids`` are memory ids, one variant
    per memory). Maps each surviving row's id, spelled as in ``row_ids``, to
    the memory it belongs to now (``None`` for a row that belongs to none).
    """
    table, key, has_namespace, has_deleted_at = _DEPENDENT_SURFACES[surface]
    ops = _ops(tx)
    ids = [str(item) for item in row_ids]
    key_sql = _text_key(ops, key)
    wanted = list(dict.fromkeys(form for item in ids for form in _spellings(ops, item)))
    stored: dict[str, str | None] = {}
    check_marker = surface == "memory_versions" and not include_secrets
    metadata_column = ", metadata" if check_marker else ""
    for start in range(0, len(wanted), _CHUNK):
        chunk = wanted[start : start + _CHUNK]
        where = [f"{key_sql} IN ({_marks(chunk)})"]
        params: list[Any] = list(chunk)
        if has_deleted_at:
            where.append("deleted_at IS NULL")
        if effective_owner:
            where.append(identity_comparison("owner_id", "?", ops.dialect))
            params.append(effective_owner)
        if has_namespace and effective_ns:
            where.append(identity_comparison("namespace", "?", ops.dialect))
            params.append(effective_ns)
        if has_namespace and not include_secrets:
            outside_vault = identity_comparison("namespace", "?", ops.dialect, operator="<>")
            where.append(f"(namespace IS NULL OR {outside_vault})")
            params.append(VAULT_NAMESPACE)
        rows = await ops.fetchall(
            f"SELECT {key} AS row_key, memory_id AS parent_key{metadata_column} "
            f"FROM {table} WHERE {' AND '.join(where)}",
            *params,
        )
        for row in rows:
            if check_marker and is_vault_designated(row):
                continue
            parent = row.get("parent_key")
            stored[str(row["row_key"])] = None if parent is None else str(parent)
    return _by_requested_id(ops, ids, stored)


async def restore_memory_group(tx: Transaction, memory_id: str, group_id: str | None) -> None:
    """Set a memory's group to exactly ``group_id``; nothing else on the row changes."""
    await _ops(tx).execute("UPDATE memories SET group_id = ? WHERE id = ?", group_id, memory_id)


async def restore_memory_version_group(tx: Transaction, *, version_id: str, group_id: str | None) -> None:
    """Set one version row's group to exactly ``group_id`` (``None`` clears it).

    Raises when no such row holds that group afterwards, so a restore cannot
    pass over a snapshot whose recorded group was not put back.
    """
    ops = _ops(tx)
    forms = _spellings(ops, str(version_id))
    await ops.execute(
        f"UPDATE memory_versions SET group_id = ? WHERE {_text_key(ops, 'id')} IN ({_marks(forms)})",
        group_id,
        *forms,
    )
    # Read back instead of counting: MySQL counts only rows whose value changed.
    stored = await fetch_memory_version_groups(tx, [str(version_id)])
    if str(version_id) not in stored or (stored[str(version_id)] or None) != (group_id or None):
        raise RuntimeError(f"group of version {version_id} was not restored")


async def fetch_memory_version_groups(tx: Transaction, version_ids: Sequence[str]) -> dict[str, str | None]:
    """The stored group of each given version row, keyed by the id as given."""
    ops = _ops(tx)
    ids = [str(item) for item in version_ids]
    wanted = list(dict.fromkeys(form for item in ids for form in _spellings(ops, item)))
    stored: dict[str, str | None] = {}
    key = _text_key(ops, "id")
    for start in range(0, len(wanted), _CHUNK):
        chunk = wanted[start : start + _CHUNK]
        rows = await ops.fetchall(
            f"SELECT {key} AS version_key, group_id FROM memory_versions WHERE {key} IN ({_marks(chunk)})", *chunk
        )
        for row in rows:
            group = row.get("group_id")
            stored[str(row["version_key"])] = None if group is None else str(group)
    return _by_requested_id(ops, ids, stored)


async def fetch_version_parent_states(tx: Transaction, version_ids: Sequence[str]) -> dict[str, str | None]:
    """Distinguish deleted history from versions absent in this store."""
    ops = _ops(tx)
    ids = [str(item) for item in version_ids]
    wanted = list(dict.fromkeys(form for item in ids for form in _spellings(ops, item)))
    stored: dict[str, str | None] = {}
    key = _text_key(ops, "id")
    for start in range(0, len(wanted), _CHUNK):
        chunk = wanted[start : start + _CHUNK]
        rows = await ops.fetchall(
            f"SELECT {key} AS version_key, memory_id, deleted_at FROM memory_versions WHERE {key} IN ({_marks(chunk)})",
            *chunk,
        )
        for row in rows:
            stored[str(row["version_key"])] = None if row["deleted_at"] is not None else str(row["memory_id"])
    return _by_requested_id(ops, ids, stored)


async def next_memory_version_number(tx: Transaction, memory_id: str, branch: str) -> int:
    """The first version number no row of ``branch`` holds, deleted rows included.

    A deleted version still occupies its number. Call it under the memory's row
    lock, which every writer of a version takes first.
    """
    ops = _ops(tx)
    if ops.dialect == "mysql":
        # A locking read sees committed rows whatever the age of the
        # transaction's snapshot, and it applies to the outer block alone.
        latest = await ops.fetchone(
            "SELECT version_num FROM memory_versions WHERE memory_id = ? AND branch = ? "
            "ORDER BY version_num DESC LIMIT 1 FOR UPDATE",
            memory_id,
            branch,
        )
        return int(latest["version_num"]) + 1 if latest else 1
    highest = await ops.scalar(
        "SELECT MAX(version_num) AS version_num FROM memory_versions WHERE memory_id = ? AND branch = ?",
        memory_id,
        branch,
    )
    return int(highest or 0) + 1


__all__ = [
    "next_memory_version_number",
    "fetch_current_dependent_rows",
    "fetch_memory_version_groups",
    "fetch_version_parent_states",
    "restore_memory_group",
    "restore_memory_version_group",
]
