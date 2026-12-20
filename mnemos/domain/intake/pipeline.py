"""Bounded, auditable intake pipeline over repository and writer interfaces."""

from __future__ import annotations

import hashlib
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

from mnemos.domain.intake.connector import (
    FetchLimits,
    FetchedAt,
    FetchRefusal,
    IntakeConnector,
)
from mnemos.domain.memory_origin import validate_origin


def _instant() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def normalize_content(content: bytes | str) -> str:
    """Apply the documented content_hash_v1 normalization."""
    text = content.decode("utf-8") if isinstance(content, bytes) else content
    text = unicodedata.normalize("NFC", text)
    return "\n".join(line.rstrip() for line in text.splitlines()).rstrip("\n") + "\n"


class MemoryWriter(Protocol):
    async def write_intake_memory(
        self, tx: Any, *, memory_id: bytes, content: str, namespace: str, owner_id: str, origin: dict[str, Any]
    ) -> None: ...


class IntakeAuditWriter(Protocol):
    async def write_intake_audit(self, tx: Any, *, op: str, payload: dict[str, Any]) -> None: ...


@dataclass(frozen=True)
class IntakeResult:
    status: str
    source_id: str
    memory_id: str | None = None
    content_hash: str | None = None
    retry_after_seconds: int | None = None
    processed_count: int = 0
    refused_count: int = 0


class IntakeEngine:
    """Pipeline orchestration; persistence behavior is supplied by its ABC."""

    def __init__(
        self,
        repository: Any,
        connectors: dict[str, IntakeConnector],
        memory_writer: MemoryWriter,
        audit_writer: IntakeAuditWriter,
        *,
        max_bytes: int = 8 * 1024 * 1024,
        timeout_seconds: float = 30.0,
        max_attempts: int = 5,
        backoff_ceiling_seconds: int = 86400,
    ) -> None:
        self.repository = repository
        self.connectors = connectors
        self.memory_writer = memory_writer
        self.audit_writer = audit_writer
        self.limits = FetchLimits(max_bytes=max_bytes, timeout_seconds=timeout_seconds)
        self.max_attempts = max_attempts
        self.backoff_ceiling_seconds = backoff_ceiling_seconds

    async def pull(self, tx: Any, source_id: str, *, manual: bool = False) -> IntakeResult:
        if manual:
            from mnemos.workers.intake import intake_enabled

            if not intake_enabled():
                raise RuntimeError("manual intake is disabled by MNEMOS_SOURCE_INTAKE_ENABLED")
        source = await self.repository.get_source(tx, source_id)
        if source is None:
            return IntakeResult("not_found", source_id)
        if not source.enabled:
            await self._audit(tx, "intake_skipped", source_id, reason="disabled")
            return IntakeResult("skipped", source_id)
        connector = self.connectors.get(source.connector)
        if connector is None:
            return await self._refuse(tx, source, "connector_unavailable")
        processed = 0
        refused = 0
        statuses: list[str] = []
        last_hash = source.last_content_hash
        last_pull = source.last_pull_at
        memory_id = None
        try:
            cfg = await connector.validate_config(source.config)
            async for fetched in connector.enumerate(
                cfg,
                since=FetchedAt(source.last_content_hash, source.last_pull_at),
                limits=self.limits,
            ):
                if isinstance(fetched, FetchRefusal):
                    refused += 1
                    statuses.append(fetched.reason)
                    await self._audit(tx, "intake_refused", source_id, reason=self._safe_reason(fetched.reason))
                    continue
                fetched_size = len(
                    fetched.content if isinstance(fetched.content, bytes) else fetched.content.encode("utf-8")
                )
                if fetched_size > self.limits.max_bytes:
                    refused += 1
                    statuses.append("size_bound")
                    await self._audit(tx, "intake_refused", source_id, reason="size_bound")
                    continue
                content = normalize_content(fetched.content)
                encoded = content.encode("utf-8")
                if len(encoded) > self.limits.max_bytes:
                    refused += 1
                    statuses.append("size_bound")
                    await self._audit(tx, "intake_refused", source_id, reason="size_bound")
                    continue
                digest = hashlib.sha256(encoded).hexdigest()
                now = fetched.retrieved_at or _instant()
                last_hash, last_pull = digest, now
                if source.last_content_hash == digest:
                    status, op, current_id, payload = "unchanged", "intake_unchanged", None, {}
                    await self._audit(tx, op, source_id, content_hash=digest)
                else:
                    hit = await self.repository.hash_seen(tx, content_hash=digest)
                    if hit is not None:
                        result = await self.repository.record_hash(
                            tx, content_hash=digest, memory_id=hit.memory_id, source_id=source_id, seen_at=now
                        )
                        current_id = result.hit.memory_id
                        status, op, payload = "dedup_hit", "intake_dedup_hit", {"origin_source_id": result.hit.source_id}
                    else:
                        from mnemos.core.ids import new_memory_id

                        candidate_id = new_memory_id().encode("utf-8")
                        reservation = await self.repository.record_hash(
                            tx, content_hash=digest, memory_id=candidate_id, source_id=source_id, seen_at=now
                        )
                        if not reservation.inserted:
                            current_id = reservation.hit.memory_id
                            status, op, payload = "dedup_hit", "intake_dedup_hit", {"origin_source_id": reservation.hit.source_id}
                        else:
                            try:
                                await self.memory_writer.write_intake_memory(
                                    tx, memory_id=candidate_id, content=content, namespace=source.namespace,
                                    owner_id=source.owner_id, origin=validate_origin({
                                        "kind": fetched.kind, "ref": fetched.ref, "title": fetched.title,
                                        "retrieved_at": now, "content_hash": digest,
                                    }),
                                )
                            except Exception:
                                await self.repository.release_hash(tx, content_hash=digest, memory_id=candidate_id)
                                return await self._failure(tx, source, manual=manual)
                            current_id = candidate_id
                            status, op, payload = "created", "intake_created", {}
                    await self._audit(tx, op, source_id, content_hash=digest, memory_id=current_id, **payload)
                await self._audit(tx, "intake_pulled", source_id, content_hash=digest, **({"memory_id": current_id} if current_id else {}))
                processed += 1
                statuses.append(status)
                memory_id = current_id or memory_id
        except Exception:
            return await self._failure(tx, source, manual=manual)

        if not processed and not refused:
            return IntakeResult("no_match", source_id)
        if refused and processed:
            status = "partial"
        elif refused:
            status = self._safe_reason(statuses[0])
        elif "created" in statuses:
            status = "created"
        elif "dedup_hit" in statuses:
            status = "dedup_hit"
        else:
            status = "unchanged"
        await self.repository.update_source_state(
            tx, source_id=source_id, last_pull_at=last_pull or _instant(), last_content_hash=last_hash,
            last_status=status, failure_count=0 if processed else source.failure_count, last_error=None,
        )
        return IntakeResult(status, source_id, memory_id, last_hash, processed_count=processed, refused_count=refused)

    @staticmethod
    def _safe_reason(reason: str) -> str:
        return reason if reason in {"size_bound", "time_bound", "address_class", "content_type", "redirect_cap", "transport_failure"} else "fetch_refused"

    async def _refuse(self, tx: Any, source: Any, reason: str) -> IntakeResult:
        safe_reason = self._safe_reason(reason)
        now = _instant()
        await self.repository.update_source_state(
            tx,
            source_id=source.source_id,
            last_pull_at=now,
            last_content_hash=source.last_content_hash,
            last_status=safe_reason,
            failure_count=source.failure_count,
            last_error=None,
        )
        await self._audit(tx, "intake_refused", source.source_id, reason=safe_reason)
        return IntakeResult(safe_reason, source.source_id)

    async def _failure(self, tx: Any, source: Any, *, manual: bool) -> IntakeResult:
        now = _instant()
        if manual:
            source = await self.repository.update_source_state(
                tx,
                source_id=source.source_id,
                last_pull_at=source.last_pull_at,
                last_content_hash=source.last_content_hash,
                last_status=source.last_status,
                failure_count=0,
                last_error=None,
            )
        updated = await self.repository.record_source_failure(
            tx,
            source_id=source.source_id,
            last_pull_at=now,
            last_status="failed" if source.failure_count + 1 >= self.max_attempts else "retrying",
            last_error="transport_failure",
        )
        interval = max(60, (source.schedule_minutes or 1) * 60)
        delay = min(interval * (2 ** max(updated.failure_count - 1, 0)), self.backoff_ceiling_seconds)
        await self._audit(
            tx,
            "intake_failed",
            source.source_id,
            attempt=updated.failure_count,
            backoff_seconds=delay,
            reason="transport_failure",
        )
        return IntakeResult(updated.last_status, source.source_id, retry_after_seconds=delay)

    async def _audit(self, tx: Any, op: str, source_id: str, **payload: Any) -> None:
        await self.audit_writer.write_intake_audit(tx, op=op, payload={"source_id": source_id, **payload})
