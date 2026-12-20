"""In-memory reference implementation of :class:`SourceIntakeRepository`.

Contract reference for V8-P11 job J1 (docs/design/SOURCE_INTAKE.md § 5.1,
§ 8, § 12). It is not a production backend: the six SQL engines get their own
implementations in later jobs and must satisfy the same contract suite
(``tests/persistence/test_source_intake_contract.py``).

Behavior pinned here:

* **Atomic.** Every method holds one ``threading.Lock`` across its check and
  its write. Arguments are validated before the lock is taken.
* **Instants are arguments; the clock is a seam.** Stored instants come from
  caller arguments. The only clock read is the future-bound check in
  ``prune_intake_history``, taken through the ``clock`` constructor argument
  (default: UTC now) so tests inject it.
* **Origin is the first source.** ``record_hash`` never changes the stored
  ``source_id``/``memory_id`` of an existing hash, never changes
  ``recorded_at``, and moves ``last_seen_at`` only forward (``max``).
* **Prune sweeps on ``last_seen_at``** (strictly earlier than the bound).
* **Bounded.** ``max_sources`` / ``max_hashes`` raise ``SourceIntakeFull``;
  list and prune limits are 1..ceiling.
* **No live views.** Records are rebuilt (validated, config deep-copied) on
  the way in and on the way out.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    SOURCE_INTAKE_FAILURE_COUNT_MAX,
    SOURCE_INTAKE_LIST_MAX_LIMIT,
    SOURCE_INTAKE_MAX_HASHES,
    SOURCE_INTAKE_MAX_SOURCES,
    SOURCE_INTAKE_PRUNE_MAX_LIMIT,
    HashHit,
    RecordHashResult,
    SourceIntakeDuplicate,
    SourceIntakeFull,
    SourceIntakeInvalid,
    SourceIntakeNotFound,
    SourceIntakeRepository,
    SourceRecord,
    Transaction,
    _si_content_hash,
    _si_exact,
    _si_int,
    _si_memory_id,
    _si_text,
    _si_timestamp,
    SOURCE_INTAKE_NAMESPACE_MAX_BYTES,
    SOURCE_INTAKE_SOURCE_ID_MAX_BYTES,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _canonical(moment: datetime) -> str:
    """Render an aware datetime in the canonical instant form."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class InMemorySourceIntakeRepository(SourceIntakeRepository):
    """Thread-safe, bounded reference implementation.

    ``tx`` is accepted and ignored: each call commits immediately under the
    lock, the in-memory analogue of one committed transaction per call.

    ``_between_check_and_write`` is a test seam: a callable invoked inside the
    critical section after a duplicate/exists check and before the write, so
    a test can widen the window and prove the lock closes it.
    """

    def __init__(
        self,
        *,
        max_sources: int = SOURCE_INTAKE_MAX_SOURCES,
        max_hashes: int = SOURCE_INTAKE_MAX_HASHES,
        clock: Callable[[], datetime] = _utc_now,
        _between_check_and_write: Callable[[], None] | None = None,
    ) -> None:
        self._max_sources = _si_int(max_sources, "max_sources", minimum=1, maximum=SOURCE_INTAKE_MAX_SOURCES)
        self._max_hashes = _si_int(max_hashes, "max_hashes", minimum=1, maximum=SOURCE_INTAKE_MAX_HASHES)
        self._clock = clock
        self._between = _between_check_and_write
        self._lock = threading.Lock()
        self._sources: dict[str, SourceRecord] = {}
        self._hashes: dict[str, HashHit] = {}

    def _window(self) -> None:
        if self._between is not None:
            self._between()

    @staticmethod
    def _out(record: SourceRecord) -> SourceRecord:
        # replace() re-runs validation and deep-copies config.
        return replace(record)

    # -- sources -------------------------------------------------------------

    async def register_source(
        self,
        tx: Transaction,
        *,
        source_id: str,
        connector: str,
        config: dict[str, Any],
        namespace: str,
        owner_id: str,
        created_at: str,
        enabled: bool,
        schedule_minutes: int | None,
    ) -> SourceRecord:
        # Construction validates every field and deep-copies the config.
        record = SourceRecord(
            source_id=source_id,
            connector=connector,
            config=config,
            namespace=namespace,
            owner_id=owner_id,
            created_at=created_at,
            enabled=enabled,
            schedule_minutes=schedule_minutes,
            last_pull_at=None,
            last_content_hash=None,
            last_status="registered",
            failure_count=0,
            last_error=None,
        )
        with self._lock:
            if record.source_id in self._sources:
                raise SourceIntakeDuplicate("source_id is already registered")
            if len(self._sources) >= self._max_sources:
                raise SourceIntakeFull("the source store is full")
            self._window()
            self._sources[record.source_id] = record
        return self._out(record)

    async def get_source(self, tx: Transaction, source_id: str) -> SourceRecord | None:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        with self._lock:
            record = self._sources.get(source_id)
            return None if record is None else self._out(record)

    async def list_sources(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        after: tuple[str, str] | None = None,
        limit: int = 100,
        enabled: bool | None = None,
    ) -> list[SourceRecord]:
        if namespace is not None:
            namespace = _si_text(namespace, "namespace", SOURCE_INTAKE_NAMESPACE_MAX_BYTES)
        limit = _si_int(limit, "limit", minimum=1, maximum=SOURCE_INTAKE_LIST_MAX_LIMIT)
        if enabled is not None:
            _si_exact(enabled, bool, "enabled")
        cursor: tuple[str, str] | None = None
        if after is not None:
            _si_exact(after, tuple, "after")
            if len(after) != 2:
                raise SourceIntakeInvalid("after must be a (created_at, source_id) pair")
            cursor = (
                _si_timestamp(after[0], "after created_at"),
                _si_text(after[1], "after source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES),
            )
        with self._lock:
            rows = [
                r
                for r in self._sources.values()
                if (namespace is None or r.namespace == namespace) and (enabled is None or r.enabled == enabled)
            ]
            rows.sort(key=lambda r: (r.created_at, r.source_id))
            if cursor is not None:
                rows = [r for r in rows if (r.created_at, r.source_id) > cursor]
            return [self._out(r) for r in rows[:limit]]

    async def set_source_enabled(self, tx: Transaction, *, source_id: str, enabled: bool) -> SourceRecord:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        _si_exact(enabled, bool, "enabled")
        with self._lock:
            record = self._sources.get(source_id)
            if record is None:
                raise SourceIntakeNotFound("no such source")
            self._window()
            updated = replace(record, enabled=enabled)
            self._sources[source_id] = updated
            return self._out(updated)

    async def delete_source(self, tx: Transaction, source_id: str) -> bool:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        with self._lock:
            if source_id not in self._sources:
                return False
            self._window()
            del self._sources[source_id]
            return True

    async def update_source_state(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_content_hash: str | None,
        last_status: str,
        failure_count: int,
        last_error: str | None,
    ) -> SourceRecord:
        last_pull_at = _si_timestamp(last_pull_at, "last_pull_at")
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        with self._lock:
            record = self._sources.get(source_id)
            if record is None:
                raise SourceIntakeNotFound("no such source")
            self._window()
            # replace() validates the new field values.
            updated = replace(
                record,
                last_pull_at=last_pull_at,
                last_content_hash=last_content_hash,
                last_status=last_status,
                failure_count=failure_count,
                last_error=last_error,
            )
            self._sources[source_id] = updated
            return self._out(updated)

    async def record_source_failure(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_status: str,
        last_error: str | None,
    ) -> SourceRecord:
        last_pull_at = _si_timestamp(last_pull_at, "last_pull_at")
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        with self._lock:
            record = self._sources.get(source_id)
            if record is None:
                raise SourceIntakeNotFound("no such source")
            self._window()
            updated = replace(
                record,
                last_pull_at=last_pull_at,
                last_status=last_status,
                last_error=last_error,
                failure_count=min(record.failure_count + 1, SOURCE_INTAKE_FAILURE_COUNT_MAX),
            )
            self._sources[source_id] = updated
            return self._out(updated)

    # -- hash index ----------------------------------------------------------

    async def hash_seen(self, tx: Transaction, *, content_hash: str) -> HashHit | None:
        content_hash = _si_content_hash(content_hash)
        with self._lock:
            hit = self._hashes.get(content_hash)
            return None if hit is None else replace(hit)

    async def record_hash(
        self,
        tx: Transaction,
        *,
        content_hash: str,
        memory_id: bytes,
        source_id: str,
        seen_at: str,
    ) -> RecordHashResult:
        candidate = HashHit(
            content_hash=content_hash,
            memory_id=memory_id,
            source_id=source_id,
            recorded_at=seen_at,
            last_seen_at=seen_at,
        )
        with self._lock:
            existing = self._hashes.get(candidate.content_hash)
            if existing is None:
                if len(self._hashes) >= self._max_hashes:
                    raise SourceIntakeFull("the hash index is full")
                self._window()
                self._hashes[candidate.content_hash] = candidate
                return RecordHashResult(hit=replace(candidate), inserted=True)
            self._window()
            winner = replace(existing, last_seen_at=max(existing.last_seen_at, candidate.last_seen_at))
            self._hashes[candidate.content_hash] = winner
            return RecordHashResult(hit=replace(winner), inserted=False)

    async def release_hash(self, tx: Transaction, *, content_hash: str, memory_id: bytes | None = None) -> bool:
        content_hash = _si_content_hash(content_hash)
        if memory_id is not None:
            memory_id = _si_memory_id(memory_id)
        with self._lock:
            existing = self._hashes.get(content_hash)
            if existing is None:
                return False
            if memory_id is not None and existing.memory_id != memory_id:
                return False
            self._window()
            del self._hashes[content_hash]
            return True

    async def prune_intake_history(self, tx: Transaction, *, older_than: str, limit: int) -> int:
        older_than = _si_timestamp(older_than, "older_than")
        limit = _si_int(limit, "limit", minimum=1, maximum=SOURCE_INTAKE_PRUNE_MAX_LIMIT)
        now = self._clock()
        if type(now) is not datetime or now.tzinfo is None:
            raise SourceIntakeInvalid("clock must return an aware datetime")
        if older_than > _canonical(now):
            raise SourceIntakeInvalid("older_than must not be in the future (prune_in_future)")
        with self._lock:
            expired = sorted(
                (h for h in self._hashes.values() if h.last_seen_at < older_than),
                key=lambda h: (h.last_seen_at, h.content_hash),
            )[:limit]
            self._window()
            for hit in expired:
                del self._hashes[hit.content_hash]
            return len(expired)
