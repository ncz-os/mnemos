"""Track source changes and reconcile provenance through the repository ABCs."""

from __future__ import annotations

import json
from collections.abc import Mapping
from functools import wraps
from typing import Any

from mnemos.core.config import pinakes_lifecycle_enabled
from mnemos.core.pinakes_rules import normalize_content_hash
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.persistence.base import CompiledRecordRepository, MemoryRepository, Transaction


def source_snapshot(row: Any) -> tuple[Any, ...] | None:
    if row is None:
        return None
    row = dict(row)
    metadata = row.get("metadata")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except ValueError:
            metadata = None
    if not isinstance(metadata, Mapping):
        metadata = {}
    permission = row.get("permission")
    if permission is None and row.get("permission_mode") is not None:
        permission = {key: row.get(key) for key in ("permission_mode", "owner_id", "group_id")}
    version = row.get("version", metadata.get("version", row.get("pinakes_version")))
    try:
        version = int(version) if version is not None else None
    except (TypeError, ValueError, OverflowError):
        version = None
    vault_state = (
        "sealed" if row.get("namespace") == VAULT_NAMESPACE else row.get("vault_state", metadata.get("vault_state"))
    )
    return (
        version,
        row.get("content_hash") or normalize_content_hash(row.get("content")),
        permission,
        vault_state,
    )


def track_source_mutation(reason: str) -> Any:
    """Keep reverse-index updates in the source mutation's transaction."""

    def decorate(mutate: Any) -> Any:
        @wraps(mutate)
        async def tracked(self: MemoryRepository, tx: Transaction, memory_id: str, **kwargs: Any) -> Any:
            repo: CompiledRecordRepository | None = getattr(self, "_source_records", None)
            if repo is None:
                return await mutate(self, tx, memory_id, **kwargs)
            await self.lock_memory_identities(tx, [memory_id])
            if not await repo.records_for_source(tx, source_memory_id=memory_id, current=True):
                return await mutate(self, tx, memory_id, **kwargs)
            prior = source_snapshot(await self.fetch_memory_by_id(tx, memory_id))
            result = await mutate(self, tx, memory_id, **kwargs)
            if result is not None:
                current = source_snapshot(await self.fetch_memory_by_id(tx, memory_id))
                if prior != current or (reason in {"soft-delete", "hard-delete"} and current is None):
                    await repo.mark_records_stale_for_sources(
                        tx,
                        source_memory_ids=[memory_id],
                        reason=reason,
                        source_change=(
                            (prior[0], prior[1]) if prior else (None, None),
                            (current[0], current[1]) if current else (None, None),
                        ),
                    )
            return result

        return tracked

    return decorate


async def repair_provenance_page(
    tx: Transaction,
    records: CompiledRecordRepository,
    memories: MemoryRepository,
    *,
    namespace: str,
    after_slug: str | None = None,
    limit: int = 50,
) -> tuple[str | None, int]:
    """Reconcile one keyset page. The returned slug resumes the scan."""
    if not pinakes_lifecycle_enabled():
        return None, 0
    if not 1 <= limit <= 100:
        raise ValueError("repair page size must be between 1 and 100")
    rows = await records.list_records(tx, namespace=namespace, after_slug=after_slug, limit=limit)
    changed = 0
    checked = {}
    for row in rows:
        if row.get("stale_at") is not None:
            continue
        for source in await records.list_record_sources(tx, namespace=namespace, slug=row["slug"]):
            memory_id = source["source_memory_id"]
            if memory_id not in checked:
                checked[memory_id] = source_snapshot(await memories.fetch_memory_by_id(tx, memory_id))
            stored = tuple(source.get(key) for key in ("source_version", "content_hash", "permission", "vault_state"))
            if checked[memory_id] != stored:
                changed += await records.mark_records_stale_for_sources(
                    tx, source_memory_ids=[memory_id], record_key=(namespace, row["slug"]), reason="repair"
                )
    return (rows[-1]["slug"] if len(rows) == limit else None), changed
