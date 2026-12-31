"""Fake ``PersistenceBackend`` for handler-level tests.

Captures calls made to ``backend.memories.*`` / ``backend.webhooks.*`` /
``backend.compression.*`` so handler tests can assert that the right
``VisibilityFilter`` and arguments are passed without depending on the
SQL dialect. The fake is NOT functional storage — methods return
configured stubs.

Slice 1d migrated handler dispatch from ``_lc._pool.acquire()`` to
``_lc._persistence_backend.transactional()``. Tests that previously
mocked ``_lc._pool`` with an asyncpg-shaped fake now mock the backend
through this helper.

Use ``install_fake_backend(monkeypatch)`` to wire the backend into
lifecycle for the duration of a test.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from contextlib import asynccontextmanager, nullcontext
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

from mnemos.persistence.types import normalize_metadata_eq
from mnemos.persistence.postgres import (
    PostgresConsultationAuditRepository,
    PostgresConsultationsRepository,
    PostgresTransaction,
)


def _content_hash(content: str) -> str:
    normalized = (content or "").replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


class _FakeMemoryRepo:
    """Captures calls made by handlers + returns configured stubs."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._returns: dict[str, Any] = {}
        self._raises: dict[str, BaseException] = {}

    def configure_return(self, method: str, value: Any) -> None:
        self._returns[method] = value

    def configure_raise(self, method: str, exc: BaseException) -> None:
        self._raises[method] = exc

    def _resolve(self, method: str, default: Any) -> Any:
        if method in self._raises:
            raise self._raises[method]
        return self._returns.get(method, default)

    async def vector_refusal(self, tx, vector, identity=None) -> str | None:
        return None  # this double has no store to disagree with

    async def list_memories(
        self,
        tx,
        *,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        limit=20,
        offset=0,
        include_archived=False,
        exclude_superseded=False,
        metadata_eq=None,
    ):
        self.calls.append(
            (
                "list_memories",
                {
                    "visibility": visibility,
                    "category": category,
                    "subcategory": subcategory,
                    "tags": tags,
                    "limit": limit,
                    "offset": offset,
                    "include_archived": include_archived,
                    "exclude_superseded": exclude_superseded,
                    "metadata_eq": metadata_eq,
                },
            )
        )
        return self._resolve("list_memories", ([], 0))

    async def get_memory(
        self, tx, memory_id, *, visibility, include_archived=False, for_update=False, include_deleted=False
    ):
        self.calls.append(
            (
                "get_memory",
                {
                    "memory_id": memory_id,
                    "visibility": visibility,
                    "include_archived": include_archived,
                    "for_update": for_update,
                },
            )
        )
        return self._resolve("get_memory", None)

    async def update_memory(self, tx, memory_id, *, visibility, fields):
        self.calls.append(
            (
                "update_memory",
                {
                    "memory_id": memory_id,
                    "visibility": visibility,
                    "fields": fields,
                },
            )
        )
        return self._resolve("update_memory", None)

    async def find_active_duplicate_by_content_hash(
        self,
        tx,
        *,
        owner_id,
        namespace,
        content_hash,
        cross_namespace=False,
    ):
        self.calls.append(
            (
                "find_active_duplicate_by_content_hash",
                {
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "content_hash": content_hash,
                    "cross_namespace": cross_namespace,
                },
            )
        )
        return self._resolve("find_active_duplicate_by_content_hash", None)

    async def bump_recall_and_get_memory(self, tx, memory_id, *, visibility):
        self.calls.append(
            (
                "bump_recall_and_get_memory",
                {"memory_id": memory_id, "visibility": visibility},
            )
        )
        return self._resolve("bump_recall_and_get_memory", None)

    async def bump_recall_counts(self, tx, memory_ids):
        self.calls.append(
            (
                "bump_recall_counts",
                {"memory_ids": list(memory_ids)},
            )
        )
        return self._resolve("bump_recall_counts", 0)

    async def backfill_missing_content_hashes(self, tx, *, batch_size=500, apply=False):
        self.calls.append(("backfill_missing_content_hashes", {"batch_size": batch_size, "apply": apply}))
        return self._resolve("backfill_missing_content_hashes", 0)

    async def find_duplicate_content_groups(self, tx, *, namespace=None):
        self.calls.append(("find_duplicate_content_groups", {"namespace": namespace}))
        return self._resolve("find_duplicate_content_groups", [])

    async def consolidate_duplicate_memories(self, tx, *, canonical_id, duplicate_ids):
        self.calls.append(
            (
                "consolidate_duplicate_memories",
                {"canonical_id": canonical_id, "duplicate_ids": list(duplicate_ids)},
            )
        )
        return self._resolve("consolidate_duplicate_memories", len(duplicate_ids))

    async def mutate_exact_duplicates(
        self,
        tx,
        *,
        canonical_id,
        duplicate_ids,
        owner_id,
        namespace,
        content_hash,
        consolidate=False,
    ):
        self.calls.append(
            (
                "mutate_exact_duplicates",
                {
                    "canonical_id": canonical_id,
                    "duplicate_ids": list(duplicate_ids),
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "content_hash": content_hash,
                    "consolidate": consolidate,
                },
            )
        )
        return self._resolve("mutate_exact_duplicates", [])

    async def delete_memory(
        self,
        tx,
        memory_id,
        *,
        visibility,
        requested_by=None,
        requested_at=None,
        request_kind="admin_purge",
        reason=None,
        source=None,
    ):
        self.calls.append(
            (
                "delete_memory",
                {
                    "memory_id": memory_id,
                    "visibility": visibility,
                    "requested_by": requested_by,
                    "requested_at": requested_at,
                    "request_kind": request_kind,
                    "reason": reason,
                    "source": source,
                },
            )
        )
        return self._resolve(
            "delete_memory",
            {
                "id": memory_id,
                "content": "remember this",
                "metadata": None,
                "verbatim_content": None,
                "compressed_content": None,
                "category": "facts",
                "subcategory": None,
                "owner_id": "alice",
                "namespace": "alice-ns",
            },
        )

    async def semantic_search(
        self,
        tx,
        *,
        embedding,
        limit,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        source_provider=None,
        source_model=None,
        source_agent=None,
        include_archived=False,
        boost_recency=False,
        recency_weight=0.15,
        exclude_superseded=False,
    ):
        self.calls.append(
            (
                "semantic_search",
                {
                    "embedding": list(embedding),
                    "limit": limit,
                    "visibility": visibility,
                    "category": category,
                    "subcategory": subcategory,
                    "tags": tags,
                    "source_provider": source_provider,
                    "source_model": source_model,
                    "source_agent": source_agent,
                    "include_archived": include_archived,
                    "boost_recency": boost_recency,
                    "recency_weight": recency_weight,
                    "exclude_superseded": exclude_superseded,
                },
            )
        )
        return self._resolve("semantic_search", [])

    async def fts_search(
        self,
        tx,
        *,
        query,
        limit,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        source_provider=None,
        source_model=None,
        source_agent=None,
        include_archived=False,
        exclude_superseded=False,
    ):
        self.calls.append(
            (
                "fts_search",
                {
                    "query": query,
                    "limit": limit,
                    "visibility": visibility,
                    "category": category,
                    "subcategory": subcategory,
                    "tags": tags,
                    "source_provider": source_provider,
                    "source_model": source_model,
                    "source_agent": source_agent,
                    "include_archived": include_archived,
                    "exclude_superseded": exclude_superseded,
                },
            )
        )
        return self._resolve("fts_search", [])

    async def insert_memory(self, tx, **kwargs):
        self.calls.append(("insert_memory", kwargs))
        return self._resolve("insert_memory", kwargs.get("memory_id"))

    async def replace_memory_tags(self, tx, memory_id, tags, *, visibility=None):
        self.calls.append(
            (
                "replace_memory_tags",
                {
                    "memory_id": memory_id,
                    "tags": list(tags),
                    "visibility": visibility,
                },
            )
        )
        return self._resolve("replace_memory_tags", True)

    async def fetch_memory_tags(self, tx, memory_ids):
        return self._resolve(
            "fetch_memory_tags",
            {memory_id: [] for memory_id in memory_ids},
        )

    async def upsert_memory_embedding(self, tx, memory_id, embedding):
        self.calls.append(
            (
                "upsert_memory_embedding",
                {
                    "memory_id": memory_id,
                    "embedding": list(embedding),
                },
            )
        )
        return self._resolve("upsert_memory_embedding", None)

    async def clear_memory_embedding(self, tx, memory_id):
        self.calls.append(
            (
                "clear_memory_embedding",
                {
                    "memory_id": memory_id,
                },
            )
        )
        return self._resolve("clear_memory_embedding", None)

    async def gather_stats(self, tx):
        from mnemos.persistence.base import MemoryStatsRow

        return self._resolve(
            "gather_stats",
            MemoryStatsRow(
                total_memories=0,
                native_memories=0,
                federated_memories=0,
            ),
        )

    def __getattr__(self, name: str) -> AsyncMock:
        # Catch-all for legacy abstract methods (fetch_memory_log, etc.)
        # that handler-level tests don't exercise. AsyncMock returns a
        # Mock-shaped value so downstream chaining doesn't crash.
        return AsyncMock()


class _FakeWebhookRepo:
    """Captures dispatch_event calls so create/update/delete handler
    tests can assert outbox semantics without a real DB."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._delivery_ids: list[str] = []
        self._raise: BaseException | None = None

    def configure_delivery_ids(self, ids: list[str]) -> None:
        self._delivery_ids = list(ids)

    def configure_raise(self, exc: BaseException) -> None:
        self._raise = exc

    async def dispatch_event(
        self,
        tx,
        event_type,
        payload,
        *,
        owner_id=None,
        namespace=None,
    ):
        self.calls.append(
            (
                "dispatch_event",
                {
                    "event_type": event_type,
                    "payload": payload,
                    "owner_id": owner_id,
                    "namespace": namespace,
                },
            )
        )
        if self._raise is not None:
            raise self._raise
        from mnemos.persistence.base import WebhookDeliveryIntent

        return [
            WebhookDeliveryIntent(
                delivery_id=did,
                subscription_id="sub-fake",
                url="https://example.com/hook",
                namespace=namespace or "default",
                owner_id=owner_id or "default",
            )
            for did in self._delivery_ids
        ]

    def __getattr__(self, name: str) -> AsyncMock:
        return AsyncMock()


class _FakeCompressionRepo:
    def __init__(self) -> None:
        self._stats = None
        self._returns: dict[str, Any] = {}

    def configure_stats(self, value: Any) -> None:
        self._stats = value

    def configure_return(self, method: str, value: Any) -> None:
        """Stub a return value for an arbitrary compression-repo method.

        Mirrors ``_FakeMemoryRepo.configure_return``. Callers that
        configure a method get a stable async function that returns
        the configured value; methods that aren't configured fall
        through to AsyncMock as before.
        """
        self._returns[method] = value

    async def gather_stats(self, tx):
        from mnemos.persistence.base import CompressionStatsRow

        return self._stats or CompressionStatsRow(
            total_compressions=0,
            average_compression_ratio=None,
            unreviewed_compressions=0,
        )

    def __getattr__(self, name: str) -> Any:
        # __getattr__ is only consulted for misses, so configured
        # methods stored on _returns are routed via this path.
        if "_returns" in self.__dict__ and name in self._returns:
            value = self._returns[name]

            async def _stub(*args, **kwargs):
                return value

            return _stub
        return AsyncMock()


class _FakeCompressionQueueRepo:
    """Fake CompressionQueueRepository (job 019e7049). Concrete defaults
    so route handlers calling ``backend.compression_queue.*`` get typed
    return values (list/int/None) instead of AsyncMock objects that fail
    Pydantic response validation. ``configure_return`` /
    ``configure_raise`` stub or fault a method."""

    def __init__(self) -> None:
        self._returns: dict[str, Any] = {}
        self._raises: dict[str, BaseException] = {}

    def configure_return(self, method: str, value: Any) -> None:
        self._returns[method] = value

    def configure_raise(self, method: str, exc: BaseException) -> None:
        self._raises[method] = exc

    def _resolve(self, method: str, default: Any) -> Any:
        if method in self._raises:
            raise self._raises[method]
        return self._returns.get(method, default)

    async def enqueue_compression(self, tx, **kwargs) -> list:
        return self._resolve("enqueue_compression", [])

    async def enqueue_all_compression(self, tx, **kwargs) -> int:
        return self._resolve("enqueue_all_compression", 0)

    async def dequeue_compression(self, tx, **kwargs) -> list:
        return self._resolve("dequeue_compression", [])

    async def mark_compression_done(self, tx, **kwargs) -> None:
        return None

    async def mark_compression_failed(self, tx, **kwargs) -> None:
        return None

    async def sweep_stale_compression(self, tx, **kwargs) -> int:
        return self._resolve("sweep_stale_compression", 0)

    async def get_queue_stats(self, tx) -> dict:
        return self._resolve(
            "get_queue_stats",
            {"total": 0, "pending": 0, "running": 0, "done": 0, "failed": 0, "variants": 0},
        )

    async def get_compressed_variants_count(self, tx) -> int:
        return self._resolve("get_compressed_variants_count", 0)

    async def get_compression_queue_status(self, tx) -> dict:
        """F-15 read-only bundle; configurable via ``configure_return`` /
        ``configure_raise``.

        Mirrors the ABC default: both values flow through
        ``_resolve`` so a ``configure_raise`` / ``configure_return`` on
        ``get_compressed_variants_count`` (or ``get_queue_stats``) is
        honoured here exactly as on a real backend.
        """
        queue = self._resolve(
            "get_queue_stats",
            {
                "total": 0,
                "pending": 0,
                "running": 0,
                "done": 0,
                "failed": 0,
                "variants": 0,
            },
        )
        variant_count = self._resolve("get_compressed_variants_count", 0)
        return self._resolve(
            "get_compression_queue_status",
            {"queue": queue, "variant_count": variant_count},
        )


class _FakeRepo:
    """Catch-all for repos handlers don't currently exercise."""

    def __getattr__(self, name: str) -> AsyncMock:
        return AsyncMock()


class FakeBackend:
    """Backend-shaped stub for handler-level tests.

    Not a full ``PersistenceBackend`` instance — does not subclass the
    ABC because tests don't need ABC enforcement and the ABC has many
    abstract methods irrelevant here. Handlers only use
    ``backend.transactional()``, ``backend.memories.*``,
    ``backend.compression.*``, and ``backend.webhooks.*``; everything
    else short-circuits to ``AsyncMock`` via ``__getattr__``.

    Tracks ``commits`` and ``rollbacks`` so atomicity tests (e.g.
    webhook outbox) can verify that an exception inside the
    ``transactional()`` block tripped a rollback rather than letting
    a partial write commit.
    """

    supports_webhooks = True

    def __init__(self) -> None:
        self.memories = _FakeMemoryRepo()
        self.compression = _FakeCompressionRepo()
        self.webhooks = _FakeWebhookRepo()
        self.compression_queue = _FakeCompressionQueueRepo()
        self.kg_triples = _FakeRepo()
        self.memory_versions = _FakeRepo()
        self.memory_branches = _FakeRepo()
        self.consultations_audit = _FakeRepo()
        self.federation = _FakeRepo()
        self.state_kv = _FakeRepo()
        self.deletion_fence = SimpleNamespace(active_for_scope=AsyncMock(return_value=None))
        # Real adapter, not a fake: handler tests exercise the actual
        # AdminLifecycleRepository against the transaction's connection
        # double, so parameter binding and SQL are the production code
        # paths rather than a stub that could drift from them.
        from mnemos.persistence.admin_lifecycle import (
            AdminLifecycleRepository as _AdminLifecycleRepo,
        )

        self.admin_lifecycle = _AdminLifecycleRepo()
        self.commits = 0
        self.rollbacks = 0

    @asynccontextmanager
    async def transactional(self):
        tx = SimpleNamespace(_fake=True, conn=SimpleNamespace(), savepoint=nullcontext)
        try:
            yield tx
        except BaseException:
            self.rollbacks += 1
            raise
        else:
            self.commits += 1

    async def close(self) -> None:
        return None


_FakeBackend = FakeBackend


class _PoolBackedTx(PostgresTransaction):
    """PostgresTransaction subclass backed by a FakeConnection.

    Inheriting from PostgresTransaction makes isinstance(tx, PostgresTransaction)
    return True, so _postgres_tx(tx) in repository methods accepts it.
    """

    def __init__(self, conn) -> None:
        # Bypass PostgresTransaction.__init__ (requires asyncpg.Connection + tx)
        # and set the same attributes directly.
        self._conn = conn
        self._tx = None
        self._closed = False
        self._after_commit = []

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _PoolBackedMemoryRepo:
    def __init__(self, pool) -> None:
        self._pool = pool
        self._tags: dict[str, list[str]] = {}

    def _visible(self, row: dict[str, Any], visibility) -> bool:
        from mnemos.persistence.visibility import VisibilityScope

        if visibility.namespace is not None and row.get("namespace") != visibility.namespace:
            return False
        # Mirror the real Oracle backend: exclude_namespaces (the secret
        # vault on the default path) is subtracted for ALL scopes incl.
        # ROOT_BYPASS. A non-NULL namespace in the exclude set is hidden;
        # NULL namespace is never a secret and is preserved. (Faithful to
        # _render_visibility, release-blocking 2026-06-13.)
        excl = tuple(getattr(visibility, "exclude_namespaces", ()) or ())
        if excl and row.get("namespace") in excl:
            return False
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            return True
        if row.get("owner_id") == visibility.user_id:
            return True
        if visibility.scope == VisibilityScope.OWN_ONLY:
            return False
        mode = int(row.get("permission_mode") or 0)
        world_readable = mode % 10 >= 4
        group_readable = (mode // 10) % 10 >= 4 and row.get("group_id") in set(visibility.group_ids)
        return world_readable or group_readable

    def _rows(
        self,
        visibility,
        *,
        category=None,
        subcategory=None,
        tags=None,
        include_archived=False,
        exclude_superseded=False,
    ) -> list[dict[str, Any]]:
        rows = [row for row in self._pool.state["memories"].values() if self._visible(row, visibility)]
        rows = [row for row in rows if row.get("deleted_at") is None]
        if not include_archived:
            rows = [row for row in rows if row.get("archived_at") is None]
        if exclude_superseded:
            rows = [row for row in rows if row.get("consolidated_into") is None and row.get("superseded_by") is None]
        if category is not None:
            rows = [row for row in rows if row.get("category") == category]
        if subcategory is not None:
            rows = [row for row in rows if row.get("subcategory") == subcategory]
        if tags:
            wanted = set(tags)
            rows = [row for row in rows if wanted.intersection(self._tags.get(row["id"], []))]
        return sorted(rows, key=lambda row: row.get("created"), reverse=True)

    async def list_memories(
        self,
        tx,
        *,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        limit=20,
        offset=0,
        include_archived=False,
        exclude_superseded=False,
        metadata_eq=None,
    ):
        rows = self._rows(
            visibility,
            category=category,
            subcategory=subcategory,
            tags=tags,
            include_archived=include_archived,
            exclude_superseded=exclude_superseded,
        )
        # FB103: exact metadata match, mirroring the SQL predicate (absent
        # key / non-string value / unparseable blob simply does not match).
        for meta_key, meta_value in normalize_metadata_eq(metadata_eq).items():
            matching: list[dict[str, Any]] = []
            for row in rows:
                blob = row.get("metadata")
                if isinstance(blob, str):
                    try:
                        blob = json.loads(blob)
                    except ValueError:
                        blob = None
                if isinstance(blob, dict) and blob.get(meta_key) == meta_value:
                    matching.append(row)
            rows = matching
        return rows[offset : offset + limit], len(rows)

    async def get_memory(
        self, tx, memory_id, *, visibility, include_archived=False, for_update=False, include_deleted=False
    ):
        row = self._pool.state["memories"].get(memory_id)
        if row is None or not self._visible(row, visibility):
            return None
        if row.get("deleted_at") is not None:
            return None
        if row.get("archived_at") is not None and not include_archived:
            return None
        return row

    async def fts_search(
        self,
        tx,
        *,
        query,
        limit,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        source_provider=None,
        source_model=None,
        source_agent=None,
        include_archived=False,
        exclude_superseded=False,
    ):
        needle = query.lower()
        rows = [
            row
            for row in self._rows(
                visibility,
                category=category,
                subcategory=subcategory,
                tags=tags,
                include_archived=include_archived,
                exclude_superseded=exclude_superseded,
            )
            if needle in row.get("content", "").lower()
        ]
        return rows[:limit]

    async def semantic_search(
        self,
        tx,
        *,
        embedding,
        limit,
        visibility,
        category=None,
        subcategory=None,
        tags=None,
        source_provider=None,
        source_model=None,
        source_agent=None,
        include_archived=False,
        boost_recency=False,
        recency_weight=0.15,
        exclude_superseded=False,
    ):
        rows = self._rows(
            visibility,
            category=category,
            subcategory=subcategory,
            tags=tags,
            include_archived=include_archived,
            exclude_superseded=exclude_superseded,
        )
        return [{**row, "similarity": 0.99} for row in rows[:limit]]

    async def insert_memory(self, tx, **kwargs):
        import json

        memory_id = kwargs["memory_id"]
        metadata = kwargs.get("metadata_json") or "{}"
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        self._pool.state["memories"][memory_id] = {
            "id": memory_id,
            "content": kwargs["content"],
            "category": kwargs["category"],
            "subcategory": kwargs.get("subcategory"),
            "created": kwargs.get("created"),
            "updated": kwargs.get("updated"),
            "metadata": metadata,
            "quality_rating": kwargs.get("quality_rating"),
            "compressed_content": None,
            "verbatim_content": kwargs.get("verbatim_content") or kwargs["content"],
            "owner_id": kwargs.get("owner_id"),
            "group_id": None,
            "namespace": kwargs.get("namespace"),
            "permission_mode": kwargs.get("permission_mode"),
            "source_model": kwargs.get("source_model"),
            "source_provider": kwargs.get("source_provider"),
            "source_session": kwargs.get("source_session"),
            "source_agent": kwargs.get("source_agent"),
            "content_hash": _content_hash(kwargs["content"]),
            "recall_count": 0,
            "last_recalled_at": None,
            "archived_at": None,
            "deleted_at": None,
            "consolidated_into": None,
        }
        return memory_id

    async def replace_memory_tags(self, tx, memory_id, tags, *, visibility=None):
        row = self._pool.state["memories"].get(memory_id)
        if row is None or row.get("deleted_at") is not None:
            return False
        if visibility is not None and not self._visible(row, visibility):
            return False
        self._tags[memory_id] = list(tags)
        return True

    async def fetch_memory_tags(self, tx, memory_ids):
        return {memory_id: list(self._tags.get(memory_id, [])) for memory_id in memory_ids}

    async def find_active_duplicate_by_content_hash(
        self,
        tx,
        *,
        owner_id,
        namespace,
        content_hash,
        cross_namespace=False,
    ):
        rows = []
        for row in self._pool.state["memories"].values():
            if row.get("owner_id") != owner_id:
                continue
            if not cross_namespace and row.get("namespace") != namespace:
                continue
            if row.get("deleted_at") is not None or row.get("archived_at") is not None:
                continue
            if row.get("consolidated_into") is not None:
                continue
            if row.get("content_hash") == content_hash:
                rows.append(row)
        if not rows:
            return None
        rows.sort(key=lambda row: (row.get("created") or "", row.get("id") or ""))
        row = rows[0]
        return {"id": row["id"], "last_recalled_at": row.get("last_recalled_at")}

    async def bump_recall_and_get_memory(self, tx, memory_id, *, visibility):
        row = self._pool.state["memories"].get(memory_id)
        if row is None or not self._visible(row, visibility):
            return None
        if row.get("deleted_at") is not None or row.get("archived_at") is not None:
            return None
        row["recall_count"] = int(row.get("recall_count") or 0) + 1
        row["last_recalled_at"] = datetime(2026, 5, 3, 12, 0, 0)
        return row

    async def backfill_missing_content_hashes(self, tx, *, batch_size=500, apply=False):
        from mnemos.domain.artemis_dedup import content_sha256

        if not apply:
            return sum(1 for row in self._pool.state["memories"].values() if row.get("content_hash") is None)
        changed = 0
        for row in sorted(
            self._pool.state["memories"].values(),
            key=lambda item: (item.get("created") or "", item.get("id") or ""),
        ):
            if changed >= batch_size:
                break
            if row.get("content_hash") is not None:
                continue
            row["content_hash"] = content_sha256(row.get("content") or "")
            row["updated"] = datetime(2026, 5, 3, 12, 0, 0)
            changed += 1
        return changed

    async def find_duplicate_content_groups(self, tx, *, namespace=None):
        grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for row in self._pool.state["memories"].values():
            if namespace is not None and row.get("namespace") != namespace:
                continue
            if row.get("deleted_at") is not None or row.get("archived_at") is not None:
                continue
            if row.get("consolidated_into") is not None or not row.get("content_hash"):
                continue
            normalized_content = (row.get("content") or "").replace("\r\n", "\n").replace("\r", "\n")
            key = (row.get("owner_id"), row.get("namespace"), row.get("content_hash"), normalized_content)
            grouped.setdefault(key, []).append(row)
        result = []
        for (owner_id, ns, content_hash, _normalized_content), rows in grouped.items():
            if len(rows) < 2:
                continue
            rows.sort(
                key=lambda row: (
                    row.get("created") or "",
                    row.get("quality_rating") if row.get("quality_rating") is not None else -1,
                    row.get("id") or "",
                ),
                reverse=True,
            )
            memory_ids = [row["id"] for row in rows]
            result.append(
                {
                    "owner_id": owner_id,
                    "namespace": ns,
                    "content_hash": content_hash,
                    "duplicate_count": len(memory_ids),
                    "memory_ids": memory_ids,
                    "keep_id": memory_ids[0],
                    "canonical_id": memory_ids[0],
                }
            )
        return result

    async def soft_delete_memory(
        self,
        tx,
        memory_id,
        *,
        visibility,
        requested_by=None,
        requested_at=None,
        request_kind="admin_purge",
        reason=None,
        source=None,
    ):
        row = self._pool.state["memories"].get(memory_id)
        if row is None or row.get("deleted_at") is not None:
            return None
        row["deleted_at"] = datetime(2026, 5, 3, 12, 0, 0)
        row["updated"] = datetime(2026, 5, 3, 12, 0, 0)
        return row

    async def consolidate_duplicate_memories(self, tx, *, canonical_id, duplicate_ids):
        changed = 0
        for duplicate_id in duplicate_ids:
            row = self._pool.state["memories"].get(duplicate_id)
            if row is None or row.get("deleted_at") is not None:
                continue
            row["consolidated_into"] = canonical_id
            row["deleted_at"] = datetime(2026, 5, 3, 12, 0, 0)
            changed += 1
        return changed

    def _exact_group_rows(self, *, canonical_id, duplicate_ids, owner_id, namespace, content_hash):
        """Rows the locked exact-group validation admits as changed targets.

        Returns ``None`` when the canonical row is not eligible, matching
        ``mnemos.persistence.exact_groups.mutate_exact_duplicates``.
        """

        def eligible(row):
            return (
                row is not None
                and row.get("owner_id") == owner_id
                and row.get("namespace") == namespace
                and row.get("content_hash") == content_hash
                and all(row.get(key) is None for key in ("deleted_at", "archived_at", "consolidated_into"))
            )

        canonical = self._pool.state["memories"].get(canonical_id)
        if not eligible(canonical):
            return None

        def normalize(value):
            return (value or "").replace("\r\n", "\n").replace("\r", "\n")

        changed = []
        for duplicate_id in sorted(set(duplicate_ids) - {canonical_id}):
            row = self._pool.state["memories"].get(duplicate_id)
            if not eligible(row) or normalize(row.get("content")) != normalize(canonical.get("content")):
                continue
            changed.append(row)
        return changed

    async def mutate_exact_duplicates(
        self,
        tx,
        *,
        canonical_id,
        duplicate_ids,
        owner_id,
        namespace,
        content_hash,
        consolidate=False,
    ):
        """Validate+soft-delete an exact group, mirroring
        ``mnemos.persistence.exact_groups`` on the fake pool state.

        The ABC default is a concrete shared implementation, so a
        duck-typed repository that omits it would silently fall through
        ``__getattr__`` to an ``AsyncMock`` returning nothing. Implement it
        against the fake state instead so apply-mode CLI paths record the
        rows they actually changed.
        """
        self.calls.append(
            (
                "mutate_exact_duplicates",
                {
                    "canonical_id": canonical_id,
                    "duplicate_ids": list(duplicate_ids),
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "content_hash": content_hash,
                    "consolidate": consolidate,
                },
            )
        )
        changed = self._exact_group_rows(
            canonical_id=canonical_id,
            duplicate_ids=duplicate_ids,
            owner_id=owner_id,
            namespace=namespace,
            content_hash=content_hash,
        )
        if changed is None:
            return None
        stamp = datetime(2026, 5, 3, 12, 0, 0)
        for row in changed:
            row["deleted_at"] = stamp
            row["updated"] = stamp
            if consolidate:
                row["consolidated_into"] = canonical_id
        return changed

    async def gather_stats(self, tx):
        from mnemos.persistence.base import MemoryStatsRow

        return MemoryStatsRow(
            total_memories=len(self._pool.state["memories"]),
            native_memories=len(self._pool.state["memories"]),
            federated_memories=0,
        )

    def __getattr__(self, name: str) -> AsyncMock:
        return AsyncMock()


class FakePoolBackedBackend:
    """Postgres-shaped backend facade over the shared conftest FakePool."""

    supports_listen_notify = True
    supports_advisory_locks = True
    supports_row_level_security = True
    supports_pgvector = True
    supports_webhooks = True

    def __new__(cls, *args, **kwargs):
        from mnemos.persistence.postgres import PostgresBackend

        if cls is FakePoolBackedBackend:
            cls = type(
                "FakePoolBackedPostgresBackend",
                (FakePoolBackedBackend, PostgresBackend),
                {},
            )
        return super(FakePoolBackedBackend, cls).__new__(cls)

    def __init__(self, pool) -> None:
        self._pool = pool
        self._memories = _PoolBackedMemoryRepo(pool)
        self._webhooks = _FakeWebhookRepo()
        self._compression = _FakeCompressionRepo()
        self._compression_queue = _FakeCompressionQueueRepo()
        self._kg_triples = _FakeRepo()
        self._memory_versions = _FakeRepo()
        self._memory_branches = _FakeRepo()
        self._consultations_audit = PostgresConsultationAuditRepository()
        self._consultations = PostgresConsultationsRepository()
        self._federation = _FakeRepo()
        self._state_kv = _FakeRepo()

    @property
    def memories(self):
        return self._memories

    @property
    def kg_triples(self):
        return self._kg_triples

    @property
    def memory_versions(self):
        return self._memory_versions

    @property
    def memory_branches(self):
        return self._memory_branches

    @property
    def compression(self):
        return self._compression

    @property
    def webhooks(self):
        return self._webhooks

    @property
    def consultations(self):
        return self._consultations

    @property
    def consultations_audit(self):
        return self._consultations_audit

    @property
    def federation(self):
        return self._federation

    @property
    def state_kv(self):
        return self._state_kv

    @asynccontextmanager
    async def transactional(self):
        pool = self._pool
        if pool is None:
            import mnemos.core.lifecycle as lc

            pool = lc._pool
        async with pool.acquire() as conn:
            yield _PoolBackedTx(conn)

    async def close(self) -> None:
        return None


def install_fake_backend(monkeypatch, *, rls_enabled: bool = False) -> FakeBackend:
    """Wire a ``FakeBackend`` into ``mnemos.core.lifecycle`` for the
    duration of the test.

    Sets ``_pool=None`` so the legacy code paths cannot accidentally
    fire, and ``_cache=None`` so handlers skip Redis. Tests that
    exercise cache invalidation can monkeypatch ``_cache`` themselves.
    """
    import mnemos.core.lifecycle as lc

    from mnemos.persistence import worker_lifecycle

    backend = FakeBackend()
    original_lookup = worker_lifecycle.active_deletion_for_scope

    async def lookup(candidate, **kwargs):
        if candidate is backend:
            return None
        return await original_lookup(candidate, **kwargs)

    monkeypatch.setattr(worker_lifecycle, "active_deletion_for_scope", lookup)
    monkeypatch.setattr(lc, "_pool", None)
    monkeypatch.setattr(lc, "_persistence_backend", backend)
    monkeypatch.setattr(lc, "_rls_enabled", rls_enabled)
    monkeypatch.setattr(lc, "_cache", None)
    return backend


# ── Real Postgres facade over a fake asyncpg-shaped connection ─────────────
#
# The OpenAI-compat gateway routes through the persistence ABC (F-06), so a
# test that wants to pin the *production* behaviour must exercise the real
# ``PostgresMemoryRepository`` / ``PostgresConsultationAuditRepository``
# instead of a hand-written stub that can drift from them. These helpers run
# those production classes over a fake connection: the SQL, the row mapping
# and the error handling are all the real code, only the socket is fake.


class _FakeAsyncpgRecord(dict):
    """``dict`` that also accepts attribute access, like an asyncpg Record.

    The Postgres repositories read some rows positionally/as attributes and
    some as mappings; a Record behaves like both.
    """

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - mirrors asyncpg
            raise AttributeError(name) from exc


def _order_by_graeae_weight_sql_order(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Python sort mirroring ``ORDER BY graeae_weight DESC NULLS LAST, model_id``."""
    return sorted(
        rows,
        key=lambda row: (
            row.get("graeae_weight") is None,
            -(row.get("graeae_weight") or 0.0),
            str(row.get("model_id") or ""),
        ),
    )


def _filters_on(normalized_sql: str, column: str) -> bool:
    """True when ``normalized_sql`` constrains ``column`` to a placeholder.

    Matches ``column = $1`` / ``column=$1`` while ignoring identifiers that
    merely *contain* the column name (``provider_metadata``) and the
    ``SELECT provider`` projection.
    """
    return re.search(rf"\b{column}\s*=\s*\$\d+", normalized_sql) is not None


def _placeholder_for(normalized_sql: str, column: str) -> int:
    """1-based parameter index that ``column = $N`` binds."""
    match = re.search(rf"\b{column}\s*=\s*\$(\d+)", normalized_sql)
    if match is None:
        raise AssertionError(f"no placeholder binds {column!r}")
    return int(match.group(1))


class FakePostgresConnection:
    """Minimal asyncpg-shaped connection serving ``model_registry`` reads.

    ``registry_rows`` are dicts with at least ``provider`` / ``model_id`` and
    optionally ``display_name``, ``available`` (default True),
    ``deprecated`` (default False) and ``graeae_weight``. The fake answers the
    registry statements the Postgres audit repository actually emits; any
    other statement gets an empty result rather than a fabricated row.

    ``fail=True`` raises on every query, which is how the tests drive the
    repository's real error paths (``[]`` for discovery, ``None`` for a
    lookup, ``ModelRegistryUnavailable`` for the single-model lookup).
    """

    def __init__(self, *, registry_rows: list[dict[str, Any]] | None = None, fail: bool = False) -> None:
        self.registry_rows: list[dict[str, Any]] = [dict(row) for row in (registry_rows or [])]
        self.fail = fail
        self.fetch_calls: list[tuple[str, tuple[Any, ...]]] = []
        self.fetchrow_calls: list[tuple[str, tuple[Any, ...]]] = []

    @staticmethod
    def _available(row: dict[str, Any]) -> bool:
        return bool(row.get("available", True)) and not bool(row.get("deprecated", False))

    def _select_registry(self, sql: str, args: tuple[Any, ...]) -> list[dict[str, Any]]:
        """Answer the registry SELECTs the audit repository emits.

        The statement is classified by *structure* (which ``model_registry``
        predicates are present and in what form), never by the order the
        clauses happen to appear in or by exact spacing: the production SQL
        writes the pair lookup ``provider = $1 AND model_id = $2`` but the
        discovery statement as a multi-line block. Anything that is not one
        of the three known shapes raises instead of returning every row —
        a fake that answers an unrecognised statement with the whole registry
        turns a real regression into a green test.
        """
        rows = [row for row in self.registry_rows if self._available(row)]
        normalized = " ".join(sql.split()).lower()
        if "from model_registry" not in normalized:
            raise AssertionError(f"unrecognised statement for FakePostgresConnection: {' '.join(sql.split())[:120]!r}")

        filters_provider = _filters_on(normalized, "provider")
        filters_model = _filters_on(normalized, "model_id")

        if filters_provider and filters_model:
            # (provider, model_id) pair lookup: the namespaced gateway form.
            provider = args[_placeholder_for(normalized, "provider") - 1]
            model_id = args[_placeholder_for(normalized, "model_id") - 1]
            return [row for row in rows if row["provider"] == provider and row["model_id"] == model_id]
        if filters_model:
            model_id = args[_placeholder_for(normalized, "model_id") - 1]
            return [row for row in rows if row["model_id"] == model_id]
        if filters_provider:
            provider = args[_placeholder_for(normalized, "provider") - 1]
            return [row for row in rows if row["provider"] == provider]
        if "order by" in normalized:
            # Discovery: the only unfiltered shape the repository emits.
            return _order_by_graeae_weight_sql_order(rows)
        raise AssertionError(f"unrecognised model_registry statement: {' '.join(sql.split())[:120]!r}")

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.fetch_calls.append((sql, args))
        if self.fail:
            raise RuntimeError("fake postgres connection failure")
        return [_FakeAsyncpgRecord(row) for row in self._select_registry(sql, args)]

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.fetchrow_calls.append((sql, args))
        if self.fail:
            raise RuntimeError("fake postgres connection failure")
        rows = self._select_registry(sql, args)
        return _FakeAsyncpgRecord(rows[0]) if rows else None

    async def execute(self, sql: str, *args: Any) -> str:
        if self.fail:
            raise RuntimeError("fake postgres connection failure")
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if self.fail:
            raise RuntimeError("fake postgres connection failure")
        return None


class FakePostgresBackend:
    """Persistence facade whose repositories are the REAL Postgres classes.

    Only the connection is fake. ``transactional()`` hands out a
    ``PostgresTransaction``, so the production ``_postgres_tx()`` type check
    passes and every SQL statement asserted in the tests is the one the
    Postgres backend really runs.
    """

    supports_listen_notify = True
    supports_advisory_locks = True
    supports_row_level_security = True
    supports_pgvector = True
    supports_webhooks = True

    def __init__(self, conn: FakePostgresConnection) -> None:
        from mnemos.persistence.postgres import (
            PostgresConsultationAuditRepository,
            PostgresMemoryRepository,
        )

        self._conn = conn
        self._memories = PostgresMemoryRepository()
        self._consultations_audit = PostgresConsultationAuditRepository()

    @property
    def memories(self) -> Any:
        return self._memories

    @property
    def consultations_audit(self) -> Any:
        return self._consultations_audit

    @asynccontextmanager
    async def transactional(self, *, isolation: Any = None, readonly: bool = False):
        yield _PoolBackedTx(self._conn)

    async def close(self) -> None:
        return None


def install_fake_postgres_backend(monkeypatch, conn: FakePostgresConnection) -> FakePostgresBackend:
    """Install the real-Postgres facade for the duration of one test.

    ``_pool`` is cleared so no legacy raw-pool path can fire; the repository
    must reach storage exclusively through ``transactional()``.
    """
    import mnemos.core.lifecycle as lc

    backend = FakePostgresBackend(conn)
    monkeypatch.setattr(lc, "_pool", None)
    monkeypatch.setattr(lc, "_persistence_backend", backend)
    monkeypatch.setattr(lc, "_cache", None)
    return backend
