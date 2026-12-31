"""Memory CRUD, search, and rehydration endpoints."""

import json
import logging
import math
import time
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
from collections.abc import Callable
from typing import Any, Generic, Optional, TypeVar
from uuid import uuid4

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse

import mnemos.core.lifecycle as _lc
from mnemos.api.content_negotiation import negotiate_narrate_format
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import (
    backend_or_503 as _backend_or_503,
    maybe_set_pg_rls as _maybe_set_pg_rls,
    require_postgres_pool_or_503,
    require_write_allowed as _require_write_allowed,
)
from mnemos.core.replica_mode import is_replica

# Shared read/write policy helpers live outside this module so the other
# route modules import them from a library instead of from this file. They
# are re-exported under their historical private names here because tests
# and in-module call sites reference ``memories.<name>``.
from mnemos.api.memory_mutations import (
    _assert_no_active_deletion,
    _assert_no_active_deletion_for_scopes,
    _invalidate_caches_after_mutation,
    _citations_http_error,
    _clear_memory_embedding,
    _merge_validated_citations,
    _merge_validated_origin,
    _metadata_for_audit,
    _origin_http_error,
    _publish_bulk_created_events,
    _publish_nats_with_timeout,
    _reembed_memory_after_patch,
    _rls_context,
    _schedule_outbox_deliveries,
    _write_memory_mutation_audit_entry,
)
from mnemos.api.read_policy import (
    _content_redacted_for_embedding,
    _mutation_visibility_for,
    _read_visibility_for,
    _redacted_for_webhook,
    _should_frame_data,
    _should_redact_secrets,
    _should_redact_secrets_for_row,
    _validate_permission_mode,
    _vault_inclusive_read_visibility_for,
)
from mnemos.core.config import runtime_env_value_stripped
from mnemos.core.embedding_identity import admit_vector, record_vector_model
from mnemos.core.ids import new_memory_id
from mnemos.core.extras import is_extra_installed, missing_extra_detail
from mnemos.core.lifecycle import (
    _get_embedding,
)
from mnemos.core.security import is_root
from mnemos.core.visibility import handle_trigger_pgerror
from mnemos.domain.search import SearchProfile, apply_decay, get_reranker, load_decay_table, resolve_profile
from mnemos.domain.artemis_dedup import (
    duplicate_content_error_body,
    evaluate_memory_create_dedup,
)
from mnemos.persistence.base import MemoryReferencedError
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_transfer_field, with_vault_designation
from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.core.server_metadata import REPLICA_METADATA_KEYS, metadata_for_update
from mnemos.domain.portability.archives import holds_only_placeholder
from mnemos.persistence.base import DuplicateMemoryError, memory_insert_succeeded
from mnemos.domain.memory_citations import CitationValidationError
from mnemos.domain.memory_origin import (
    OriginValidationError,
    StoredMetadataError,
    origin_metadata_update,
    validate_origin,
)
from mnemos.persistence.types import METADATA_EQ_MAX_KEYS, normalize_metadata_eq
from mnemos.persistence.nats_events import safe_subject_segment
from mnemos.persistence.savepoint_state import is_transaction_fatal_error
from mnemos.domain.models import (
    DEFAULT_SEMANTIC_FLOOR,
    DEFAULT_SEMANTIC_MARGIN_FLOOR,
    METRIC_COSINE_DISTANCE,
    MAX_TAGS_PER_REQUEST,
    SEMANTIC_SCORE_KEY,
    is_ood_result_set,
    BulkCreateRequest,
    BulkCreateResponse,
    MemoryCreateRequest,
    MemoryItem,
    MemoryListRequest,
    MemoryListResponse,
    MemorySearchRequest,
    MemoryUpdateRequest,
    MemorySupersessionRequest,
    RehydrationRequest,
    RehydrationResponse,
    normalize_similarity,
    row_to_memory as _row_to_memory,
    supersession_banner,
    rows_to_memories as _rows_to_memories,
    score_to_similarity,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")
router = APIRouter(prefix="/v1", tags=["memories"])


async def _attach_memory_tags(backend, tx, rows: list) -> list[dict]:
    """Attach sorted tag lists without backend-specific aggregation SQL."""
    if not rows:
        return []
    materialized = [dict(row.items()) if hasattr(row, "items") else dict(row) for row in rows]
    tags_by_id = await backend.memories.fetch_memory_tags(
        tx,
        [str(row["id"]) for row in materialized],
    )
    for row in materialized:
        row["tags"] = tags_by_id.get(str(row["id"]), [])
    return materialized


async def _attach_memory_tags_one(backend, tx, row):
    rows = await _attach_memory_tags(backend, tx, [row] if row is not None else [])
    return rows[0] if rows else None


@dataclass
class _BulkCreateCandidate:
    index: int
    memory: MemoryCreateRequest
    memory_id: str
    verbatim: str
    owner_id: str
    namespace: str
    metadata: dict
    permission_mode: int
    embedding_content: str
    embedding: list[float] | None = None


# ``_write_memory_mutation_audit_entry`` and friends live in
# mnemos.api.memory_mutations and are imported at the top of this module;
# keeping the historical ``memories.<name>`` aliases is what the route
# modules and tests rely on.
class _StaticSetting(Generic[_T]):
    """A startup-time setting: read once from the environment, then frozen.

    M7: SEMANTIC_FLOOR / MARGIN_FLOOR / OOD_GATE are fleet-wide rollout
    knobs. Reading them per request meant every search re-parsed the env, an
    invalid value re-logged its warning on every call, and the value could
    change between two requests in the same process. One read, one answer.

    The first read is deferred to the first ``.value`` access so importing
    this router never freezes an environment the operator is still setting up.
    """

    __slots__ = ("name", "default", "normalize", "log_tag", "_resolved", "_value")

    def __init__(self, name: str, default: _T, normalize: Callable[[str], _T | None], log_tag: str) -> None:
        self.name = name
        self.default = default
        self.normalize = normalize
        self.log_tag = log_tag
        self._resolved = False
        self._value = default

    @property
    def value(self) -> _T:
        if not self._resolved:
            self.reload()
        return self._value

    def reload(self) -> _T:
        self._resolved = True
        raw = runtime_env_value_stripped(self.name)
        normalized = None if raw is None or raw == "" else self.normalize(raw)
        if normalized is None:
            if raw:
                logger.warning("%s invalid %s=%r; using default %r", self.log_tag, self.name, raw, self.default)
            self._value = self.default
        else:
            self._value = normalized
        return self._value


def _normalize_unit_interval(raw: str) -> float | None:
    """Parse a [0, 1] float; ``None`` means "invalid, use the default"."""
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    # Reject NaN/inf — float() accepts them but the clamp would silently
    # turn them into 1.0/0.0, contradicting "invalid -> default".
    if not math.isfinite(val):
        return None
    # Clamp to [0, 1] to match the request field's bounds; a stray large
    # env value would otherwise empty nearly every unanchored semantic set
    # (ngc-review 2026-06-13). 0.0 = gate disabled.
    return max(0.0, min(1.0, val))


def _normalize_ood_gate(raw: str) -> bool:
    return raw.strip().lower() not in ("0", "false", "no", "off")


_STATIC_SEMANTIC_FLOOR = _StaticSetting(
    "MNEMOS_SEMANTIC_FLOOR",
    DEFAULT_SEMANTIC_FLOOR,
    _normalize_unit_interval,
    "[VECTOR]",
)
_STATIC_SEMANTIC_MARGIN_FLOOR = _StaticSetting(
    "MNEMOS_SEMANTIC_MARGIN_FLOOR",
    DEFAULT_SEMANTIC_MARGIN_FLOOR,
    _normalize_unit_interval,
    "[VECTOR]",
)
_STATIC_OOD_GATE = _StaticSetting(
    "MNEMOS_SEMANTIC_OOD_GATE",
    True,
    _normalize_ood_gate,
    "[VECTOR]",
)


def _reload_static_settings() -> None:
    """Re-read the startup-time rollout knobs (tests and in-process reloads)."""
    _STATIC_SEMANTIC_FLOOR.reload()
    _STATIC_SEMANTIC_MARGIN_FLOOR.reload()
    _STATIC_OOD_GATE.reload()


def effective_semantic_floor() -> float:
    """Default semantic relevance floor applied when a caller does not
    pass min_score. Operator-overridable fleet-wide via
    MNEMOS_SEMANTIC_FLOOR (set 0.0 to restore legacy top-k-nearest
    behavior for clients that pre-date the floor). Clamped to [0, 1].
    Invalid values fall back to DEFAULT_SEMANTIC_FLOOR.
    Read once (M7) — see :class:`_StaticSetting`; call
    :func:`_reload_static_settings` after changing the environment in-process.
    """
    return _STATIC_SEMANTIC_FLOOR.value


def effective_semantic_margin_floor() -> float:
    """Default MARGIN floor for the OOD (nonsense-query) gate, applied when a
    caller does not pass min_margin. Operator-overridable fleet-wide via
    MNEMOS_SEMANTIC_MARGIN_FLOOR (set 0.0 to DISABLE the margin/anchor gate
    and keep the absolute-floor behavior only). Invalid / non-finite values
    fall back to DEFAULT_SEMANTIC_MARGIN_FLOOR. Negative clamps to 0 (disabled).
    Read once (M7) — see :class:`_StaticSetting`.
    """
    return _STATIC_SEMANTIC_MARGIN_FLOOR.value


def _resolve_margin_floor(request_min_margin) -> float:
    """Single source of truth for the OOD margin floor actually applied to a
    request: a per-request override if finite & in range, else the env/default.
    Returned value is finite and clamped to [0, 1], so a caller that bypasses
    request-field validation with an out-of-range/non-finite min_margin still
    gates identically to one that passes a validated value (ngc-review
    2026-06-13).
    """
    if request_min_margin is not None:
        try:
            v = float(request_min_margin)
        except (TypeError, ValueError):
            v = None
        if v is not None and math.isfinite(v):
            return max(0.0, min(1.0, v))
    return effective_semantic_margin_floor()


def ood_gate_enabled() -> bool:
    """Master on/off for the OOD (nonsense-query) margin+anchor gate. Defaults
    ON (UAT-mandated, recall-first: empirically 0 false-negatives). Operators
    flip it OFF fleet-wide with MNEMOS_SEMANTIC_OOD_GATE in
    {0,false,no,off} (case-insensitive). Independent of, and ANDed with, the
    per-request/min_margin opt-out (min_margin=0.0 also disables it for one
    call). Exposed as a named flag so the behavior change is explicit and
    reversible without a code change (ngc-review 2026-06-13).

    ROLLOUT DECISION: default ON is UAT-mandated and empirically safe (0
    false-negatives over 15 genuine queries incl. paraphrases; the gate only
    drops a result set that is BOTH unanchored — after morphological stemming
    — AND flat-scored). The named flag + per-request min_margin=0.0 are the
    rollback levers; set MNEMOS_SEMANTIC_OOD_GATE=0 to restore pre-gate recall
    instantly. Residual risk: a genuine zero-lexical-overlap paraphrase with a
    flat distribution; none was observed in tuning.
    Read once (M7) — see :class:`_StaticSetting`.
    """
    return _STATIC_OOD_GATE.value


NatsPublishIntent = tuple[str, dict, str]


def _log_search_phase(trace_id: str, started_at: float, phase: str) -> None:
    elapsed_ms = int((time.monotonic() - started_at) * 1000)
    logger.info("[search:%s] %s done in %dms", trace_id, phase, elapsed_ms)


async def _get_embeddings_batch(texts: list[str]) -> list[list[float]]:
    """Embed a request batch through the process embedder."""
    from mnemos.runtime.embedder import get_embedder

    return await get_embedder().embed_batch(texts)


class _BulkTransactionEnded(RuntimeError):
    """The transaction of a bulk write ended before all items were processed."""


@asynccontextmanager
async def _bulk_transaction(backend):
    """One bulk write transaction: either it commits or the request reports an error."""
    try:
        async with backend.transactional() as tx:
            yield tx
    except _BulkTransactionEnded as exc:
        logger.error("bulk create transaction ended early; no item was stored: %s", exc.__cause__)
        raise HTTPException(
            status_code=503,
            detail="The batch was not stored; try again",
            headers={"Retry-After": "1"},
        ) from exc


@asynccontextmanager
async def _bulk_item_savepoint(tx):
    """Undo one item on failure, keeping the items before it.

    A failure that ends the whole transaction takes the earlier items with it,
    and its savepoints. So does a savepoint that cannot be set, undone or
    released. These are raised as :class:`_BulkTransactionEnded` instead of an
    item error.
    """
    failure: Exception | None = None
    try:
        async with tx.savepoint():
            try:
                yield
            except Exception as exc:
                failure = exc
                raise
    except Exception as exc:
        if exc is failure and not is_transaction_fatal_error(exc):
            raise
        raise _BulkTransactionEnded("the transaction cannot continue") from (failure or exc)


def _row_archived_at(row) -> object | None:
    try:
        return row.get("archived_at")
    except AttributeError:
        try:
            return row["archived_at"]
        except (KeyError, IndexError, TypeError):
            return None


def _is_memory_owner(row, user: UserContext) -> bool:
    try:
        owner_id = row.get("owner_id")
    except AttributeError:
        try:
            owner_id = row["owner_id"]
        except (KeyError, IndexError, TypeError):
            owner_id = None
    return owner_id == user.user_id


# #183: removed `_read_visibility_predicate` adapter — defined but
# never called. Callers either pull `read_visibility_predicate`
# directly from mnemos.core.visibility or use one of the
# `_listing_visibility_for` / `_mutation_visibility_for` helpers.


async def _bump_recall_counters(memory_ids: list) -> None:
    """Increment recall_count + set last_recalled_at for a hit set.

    Replica mode: search must stay fully read-only, so the counter bump is
    skipped entirely on a standby (the write would fail with
    "read-only transaction" and the background task would log it).

    Called fire-and-forget after a search returns its response, so
    counter updates don't add latency to the user-visible search path.
    Failures log and swallow — recall counters are observability, not
    user-content correctness.

    Single UPDATE for the whole hit set, so search hits with N memories
    cost one DB round-trip not N.

    The UPDATE is issued by the persistence repository
    (``backend.memories.bump_recall_counts``), NOT by hand-written SQL
    here. The previous implementation ran Postgres-only SQL
    (``WHERE id = ANY($1::text[])``, ``now()``) through the
    backend-neutral ``backend.transactional()`` seam: on SQLite / MySQL /
    MariaDB / Oracle / Db2 that statement raises, the error is swallowed
    by the ``except`` below, and recall counters therefore NEVER moved on
    every backend except Postgres. Routing through the ABC is what makes
    the counters move everywhere.
    """
    from mnemos.core.replica_mode import replica_mode_enabled as _replica_active

    if _replica_active():
        return
    if not memory_ids:
        return
    try:
        backend = _backend_or_503()
        async with backend.transactional() as tx:
            await backend.memories.bump_recall_counts(tx, list(memory_ids))
    except Exception as e:
        logger.warning(f"[RECALL] bump failed for {len(memory_ids)} ids: {e}")


def _parse_metadata_eq_query(raw: Any) -> dict[str, str]:
    """Turn repeated ``?meta=key:value`` params into an exact-match filter.

    Split on the FIRST colon only, so a value may contain colons (timestamps,
    URLs). Nothing is stripped: the match is exact, so ``meta=job_id:J-1 ``
    asks for the value with the trailing space. Keys and values are then
    validated by ``normalize_metadata_eq`` (which is also what the SQL
    builders call), and a 400 names the offending pair.
    """
    if not isinstance(raw, list):
        return {}
    pairs: dict[str, str] = {}
    for item in raw:
        if not isinstance(item, str) or ":" not in item:
            raise HTTPException(status_code=400, detail="meta must be key:value")
        key, _, value = item.partition(":")
        pairs[key] = value
    return pairs


def _optional_savepoint(tx: Any) -> Any:
    """A savepoint on ``tx``, or nothing for a transaction without them."""
    savepoint = getattr(tx, "savepoint", None)
    return savepoint() if callable(savepoint) else nullcontext()


@router.get("/memories", response_model=MemoryListResponse)
async def list_memories(
    category: Optional[str] = None,
    subcategory: Optional[str] = None,
    tags: Optional[list[str]] = Query(None, max_length=MAX_TAGS_PER_REQUEST),
    namespace: Optional[str] = None,
    include_archived: bool = False,
    exclude_superseded: bool = False,
    current_only: bool = False,
    limit: int = Query(20, ge=1, le=500),
    offset: int = Query(0, ge=0),
    operational: bool = False,
    meta: Optional[list[str]] = Query(
        None,
        max_length=METADATA_EQ_MAX_KEYS,
        description=(
            "Exact-match filter on top-level metadata string fields, repeatable as ``key:value``; all pairs must match"
        ),
    ),
    user: UserContext = Depends(get_current_user),
):
    """List memories.

    ``?meta=job_id:J-1`` answers "every memory whose metadata has "
    ``job_id`` exactly ``J-1``" — the structured status read-back. FTS /
    substring search also returns rows that merely mention the id.
    """
    backend = _backend_or_503()
    # Cross-namespace request rejected explicitly for non-root —
    # don't silently scope and hide rows. Root callers may pass any
    # namespace for cross-tenant audit lookups.
    root = is_root(user)
    if not root and namespace and namespace != user.namespace:
        raise HTTPException(
            status_code=403,
            detail="cross-namespace list requires root",
        )
    if operational and not root:
        raise HTTPException(
            status_code=403,
            detail="operational (verbatim, unframed) recall requires root",
        )
    if include_archived and not root:
        raise HTTPException(
            status_code=403,
            detail="include_archived requires root",
        )
    effective_namespace = namespace if root else user.namespace
    # Vault DISCOVERY (2026-06-19): root/trusted listing surfaces vault
    # rows tagged ``vaulted`` so an agent can find credential-class
    # memories. Content stays redacted here (``_should_redact_secrets``
    # below still returns True on the default path); the secret value is
    # fetched with get_memory(id). Non-root callers never see the vault
    # (include_vault is gated on root inside the factory).
    visibility = VisibilityFilter.for_read(
        user,
        namespace=effective_namespace,
        include_vault=root,
    )
    # When invoked directly (internal callers, unit tests) rather than through
    # FastAPI's dependency resolution, limit/offset arrive as the Query(...)
    # sentinels declared as their defaults. Fall back to those defaults so
    # MemoryListRequest still validates (FastAPI always passes real ints).
    if not isinstance(limit, int):
        limit = 20
    if not isinstance(offset, int):
        offset = 0
    if not isinstance(tags, list):
        tags = None
    try:
        metadata_eq = normalize_metadata_eq(_parse_metadata_eq_query(meta))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    list_request = MemoryListRequest(
        category=category,
        subcategory=subcategory,
        tags=tags,
        namespace=namespace,
        include_archived=include_archived,
        exclude_superseded=exclude_superseded,
        current_only=current_only,
        limit=limit,
        offset=offset,
        operational=operational,
    )
    exclude_superseded_effective = bool(list_request.exclude_superseded or list_request.current_only)
    tags = list_request.tags

    async with backend.transactional() as tx:
        await _maybe_set_pg_rls(tx, user)
        rows, total = await backend.memories.list_memories(
            tx,
            visibility=visibility,
            category=category,
            subcategory=subcategory,
            tags=tags,
            limit=limit,
            offset=offset,
            include_archived=include_archived,
            exclude_superseded=exclude_superseded_effective,
            metadata_eq=metadata_eq or None,
        )
        rows = await _attach_memory_tags(backend, tx, rows)
    redact = _should_redact_secrets(user, namespace=effective_namespace)
    frame = _should_frame_data(user, operational=operational)
    return MemoryListResponse(
        count=total,
        memories=[_row_to_memory(r, redact_secrets=redact, frame_data=frame) for r in rows],
    )


def _require_restore_enabled() -> None:
    """The availability rule of the admin restore route, for a restore asked by GET."""
    from mnemos.core.config import get_settings

    if not is_extra_installed("persephone"):
        raise HTTPException(
            status_code=503,
            detail=missing_extra_detail("persephone", label="PERSEPHONE"),
        )
    if not get_settings().persephone.enabled:
        raise HTTPException(
            status_code=503, detail="PERSEPHONE archival is disabled; set MNEMOS_PERSEPHONE_ENABLED=true"
        )


@router.get("/memories/{memory_id}", response_model=MemoryItem)
async def get_memory(
    memory_id: str,
    request: Request,
    include_archived: bool = False,
    restore: bool = False,
    operational: bool = False,
    user: UserContext = Depends(get_current_user),
):
    """Fetch a memory by id.

    Content-negotiation surface (Accept header):
      * default / ``application/json`` / ``*/*`` — returns the JSON
        ``MemoryItem`` (existing behaviour, unchanged).
      * ``text/plain`` — returns the prose narration body, framed as
        untrusted retrieved DATA.
      * ``application/x-apollo-dense`` — returns the winning variant
        content (APOLLO dense form) framed as untrusted retrieved DATA.

    All representations honour the same ``VisibilityFilter.for_read``
    read contract — owner, federated, world-readable, and group-
    readable memories are returned identically across Accept values,
    so a memory the caller could read as JSON cannot 404 under
    ``Accept: text/plain``. ``Vary: Accept`` is set on every
    representation so caches keyed on URL alone never replay a JSON
    body to a text/plain caller (or vice-versa).
    """
    accept = request.headers.get("accept", "") if request else ""
    narrate_format = negotiate_narrate_format(accept)

    backend = _backend_or_503()
    if operational and not is_root(user):
        raise HTTPException(
            status_code=403,
            detail="operational (verbatim, unframed) recall requires root",
        )
    # Root callers see everything (namespace=None); non-root callers
    # are pinned to their namespace by the visibility factory. 404
    # (not 403) keeps other-tenant memory existence invisible — same
    # contract as the legacy handler.
    visibility = VisibilityFilter.for_read(
        user,
        namespace=None if is_root(user) else user.namespace,
        # GET-by-id is an EXPLICIT fetch: for ROOT callers, knowing the
        # exact memory id is itself the opt-in, so the vault namespace
        # is NOT excluded — fleet agents fetch a credential they hold
        # the id for without an include_secrets flag. (Search/list/
        # rehydrate DO exclude it for everyone because those enumerate.)
        # Secret vault (release-blocking 2026-06-13): for NON-ROOT
        # callers the vault MUST stay excluded so a non-root user who
        # knows/guesses a vault memory id cannot fetch it — the row is
        # filtered out and the handler returns 404 (not-found), keeping
        # vault-row existence invisible. Vault GET-by-id is therefore
        # root-only by construction.
        include_secrets=is_root(user),
    )
    body: Optional[str] = None
    row = None
    async with backend.transactional() as tx:
        await _maybe_set_pg_rls(tx, user)
        row = await backend.memories.get_memory(
            tx,
            memory_id,
            visibility=visibility,
            include_archived=True,
        )
        if not row:
            raise HTTPException(status_code=404, detail="Memory not found")
        row = await _attach_memory_tags_one(backend, tx, row)
        archived_at = _row_archived_at(row)
        if archived_at is not None:
            if restore:
                # Checked again, on the row as stored, in the transaction that restores.
                pass
            elif include_archived:
                from fastapi.encoders import jsonable_encoder

                return JSONResponse(
                    content=jsonable_encoder(
                        _row_to_memory(
                            row,
                            include_compressed=True,
                            redact_secrets=_should_redact_secrets_for_row(user, row),
                            frame_data=_should_frame_data(user, operational=operational),
                        )
                    ),
                    headers={"Vary": "Accept"},
                )
            else:
                archived_at_text = archived_at.isoformat() if hasattr(archived_at, "isoformat") else str(archived_at)
                return JSONResponse(
                    status_code=410,
                    content={
                        "archived": True,
                        "archived_at": archived_at_text,
                        "restore_endpoint": f"/admin/persephone/restore/{memory_id}",
                    },
                    headers={"Vary": "Accept"},
                )
        # Variant lookup must run inside the same transaction as the
        # memory fetch so a SQLite backend (single shared connection)
        # sees a consistent view, and so the visibility-gated row and
        # the variant we narrate from it cannot drift across a
        # concurrent compression-write boundary.
        if narrate_format is not None:
            from mnemos.api.routes.narrate import build_narration_body

            body = await build_narration_body(
                backend,
                tx,
                row,
                narrate_format,
                redact=_should_redact_secrets_for_row(user, row),
            )

    if restore:
        # One transaction reads the stored archive state, applies the rules of
        # the admin restore route to it and restores. A live memory is left as
        # it is, so the request stays a plain read for it.
        from mnemos.audit.route_helper import AuditChainContinuityError

        restored = False
        try:
            async with backend.transactional() as tx:
                state = await backend.admin_lifecycle.fetch_memory_archive_state(tx, memory_id)
                if state is not None and state["archived_at"] is not None:
                    _require_write_allowed()
                    _require_restore_enabled()
                    if not is_root(user) and (
                        state["owner_id"] != user.user_id or state["namespace"] != user.namespace
                    ):
                        raise HTTPException(
                            status_code=403,
                            detail="restore requires root or memory owner in the same namespace",
                        )
                    await backend.admin_lifecycle.restore_memory(
                        tx,
                        memory_id,
                        user.user_id,
                        expected_owner_id=None if is_root(user) else user.user_id,
                        expected_namespace=None if is_root(user) else user.namespace,
                    )
                    restored = True
        except AuditChainContinuityError as exc:
            raise HTTPException(status_code=503, detail="required audit write unavailable") from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if restored:
            await _invalidate_caches_after_mutation()
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            row = await backend.memories.get_memory(
                tx,
                memory_id,
                visibility=visibility,
                include_archived=False,
            )
            if not row:
                raise HTTPException(status_code=404, detail="Memory not found after restore")
            row = await _attach_memory_tags_one(backend, tx, row)
            if narrate_format is not None:
                from mnemos.api.routes.narrate import build_narration_body

                body = await build_narration_body(
                    backend,
                    tx,
                    row,
                    narrate_format,
                    redact=_should_redact_secrets_for_row(user, row),
                )

    # Vary: Accept on every successful representation. Unifies cache
    # behaviour even when the negotiated branch was not taken (a
    # JSON-first response cached without Vary could otherwise be
    # replayed to a later text/plain caller). Setting on the JSONResponse
    # path requires building it explicitly so the header is on the
    # serialised response — relying on FastAPI's response_model would
    # bypass our header injection.
    if narrate_format is not None:
        media_type = "text/plain" if narrate_format == "prose" else "application/x-apollo-dense"
        narrated_body = body or ""
        # Content-negotiated prose/dense is an agent-facing retrieval path
        # just like JSON get/list/search. Frame it as untrusted DATA unless
        # root explicitly requested operational verbatim recall.
        if _should_frame_data(user, operational=operational):
            from mnemos.core.injection_defense import defend as _defend_untrusted

            narrated_body = _defend_untrusted(narrated_body)
        headers = {"Vary": "Accept"}
        if row.get("consolidated_into"):
            from urllib.parse import quote

            item = _row_to_memory(row, redact_secrets=True)
            if notice := supersession_banner(item.model_dump()):
                headers["X-MNEMOS-Supersession"] = quote(notice)
        return PlainTextResponse(narrated_body, media_type=media_type, headers=headers)

    from fastapi.encoders import jsonable_encoder

    # GET-by-id is the ROOT explicit-fetch escape hatch, but narrowed to
    # VAULT rows only (ngc-review 2026-06-13): root fetching the exact id of
    # a VAULT memory gets full content (fleet agents fetch a credential they
    # hold the id for — task contract "Fleet/root explicit … GET-by-id still
    # gets full content"). Root fetching a NON-vault memory by id still has
    # any incidental credential span masked — an ordinary root read must not
    # leak an accidental span. Non-root never reaches a vault row (-> 404)
    # and is always redacted.
    memory_item = _row_to_memory(
        row,
        include_compressed=True,
        redact_secrets=_should_redact_secrets_for_row(user, row),
        frame_data=_should_frame_data(user, operational=operational),
    )
    return JSONResponse(
        content=jsonable_encoder(memory_item),
        headers={"Vary": "Accept"},
    )


def _render_content_preview(content: Optional[str], include_content: bool) -> Optional[str]:
    """Full content when the caller asked for it, first-200-chars preview
    otherwise. Returning None stays None — the engine produced no output."""
    if content is None:
        return None
    if include_content:
        return content
    return content if len(content) <= 200 else content[:200] + "…"


@router.get("/memories/{memory_id}/compression-manifests")
async def get_compression_manifests(
    memory_id: str,
    include_content: bool = Query(
        False,
        description=(
            "Return full compressed_content for the winning variant and "
            "every candidate. Default returns a 200-character preview to "
            "keep responses small; flip for deep audit inspection."
        ),
    ),
    user: UserContext = Depends(get_current_user),
):
    """Return the v3.1 compression audit trail for a memory.

    Two sections:
      * `variant`  — the current winning dense form (or null if no contest
                     has produced a winner yet). Pointer into the contest
                     candidate that "won" most recently.
      * `contests` — every historical contest, grouped by contest_id,
                     ordered most recent first. Each contest lists every
                     engine attempt with scoring fields and reject_reason.

    The response shape mirrors the v3.1 compression schema exactly so
    operators can reason about what was tried, what scored how, and why
    each engine was or wasn't picked.
    """
    pool = require_postgres_pool_or_503(route_label="GET /v1/memories/{memory_id}/compression-manifests")

    async with pool.acquire() as conn:
        async with _rls_context(conn, user):
            # Enforce memory visibility — check owner + namespace for
            # non-root so manifests for cross-tenant memories don't
            # leak their existence. RLS (when enabled) scopes owner_id
            # but never namespace; the app-layer filter here is
            # defense-in-depth for the RLS-disabled case too.
            # Non-root visibility matches GET by id: the vault namespace and
            # vault-marked rows are not found.
            if is_root(user):
                found = await conn.fetchrow(
                    "SELECT namespace, content, verbatim_content, compressed_content AS stored_compressed_content, "
                    "metadata FROM memories WHERE id = $1 AND deleted_at IS NULL",
                    memory_id,
                )
            else:
                found = await conn.fetchrow(
                    "SELECT namespace, content, verbatim_content, compressed_content AS stored_compressed_content, "
                    "metadata FROM memories WHERE id = $1 AND owner_id = $2 AND namespace = $3 "
                    "AND deleted_at IS NULL AND namespace <> $4 AND "
                    + unmarked_vault_sql("metadata", dialect="postgres"),
                    memory_id,
                    user.user_id,
                    user.namespace,
                    VAULT_NAMESPACE,
                )
            if not found:
                raise HTTPException(status_code=404, detail="Memory not found")
            redact = _should_redact_secrets_for_row(user, found)

            variant_row = await conn.fetchrow(
                """
                SELECT engine_id, engine_version, compressed_content,
                       compressed_tokens, compression_ratio, quality_score,
                       composite_score, scoring_profile, judge_model,
                       selected_at, winner_candidate_id
                FROM memory_compressed_variants
                WHERE memory_id = $1
                """,
                memory_id,
            )

            candidate_rows = await conn.fetch(
                """
                SELECT contest_id, engine_id, engine_version,
                       compressed_content, original_tokens, compressed_tokens,
                       compression_ratio, quality_score, speed_factor,
                       composite_score, scoring_profile, elapsed_ms,
                       judge_model, gpu_used, is_winner, reject_reason,
                       manifest, created
                FROM memory_compression_candidates
                WHERE memory_id = $1
                ORDER BY created ASC, is_winner DESC, engine_id
                """,
                memory_id,
            )

    sources = dict(found)
    if variant_row is not None:
        sources["compressed_content"] = variant_row["compressed_content"]

    def _shown(content: Optional[str]) -> Optional[str]:
        if redact and content:
            from mnemos.core.secret_detection import redact_text_from_row

            content = redact_text_from_row(content, sources)
        return _render_content_preview(content, include_content)

    variant: Optional[dict] = None
    if variant_row is not None:
        variant = {
            "engine_id": variant_row["engine_id"],
            "engine_version": variant_row["engine_version"],
            "compressed_content": _shown(variant_row["compressed_content"]),
            "compressed_tokens": variant_row["compressed_tokens"],
            "compression_ratio": variant_row["compression_ratio"],
            "quality_score": variant_row["quality_score"],
            "composite_score": variant_row["composite_score"],
            "scoring_profile": variant_row["scoring_profile"],
            "judge_model": variant_row["judge_model"],
            "selected_at": (variant_row["selected_at"].isoformat() if variant_row["selected_at"] else None),
            "winner_candidate_id": (
                str(variant_row["winner_candidate_id"]) if variant_row["winner_candidate_id"] else None
            ),
        }

    contests: dict[str, dict] = {}
    for row in candidate_rows:
        cid = str(row["contest_id"])
        bucket = contests.setdefault(
            cid,
            {
                "contest_id": cid,
                "started_at": row["created"],
                "candidates": [],
            },
        )
        # earliest created row's timestamp represents the contest start
        if row["created"] < bucket["started_at"]:
            bucket["started_at"] = row["created"]

        manifest_field = row["manifest"]
        if isinstance(manifest_field, str):
            try:
                manifest_field = json.loads(manifest_field)
            except Exception:
                manifest_field = {"_raw": manifest_field}

        bucket["candidates"].append(
            {
                "engine_id": row["engine_id"],
                "engine_version": row["engine_version"],
                "compressed_content": _shown(row["compressed_content"]),
                "original_tokens": row["original_tokens"],
                "compressed_tokens": row["compressed_tokens"],
                "compression_ratio": row["compression_ratio"],
                "quality_score": row["quality_score"],
                "speed_factor": row["speed_factor"],
                "composite_score": row["composite_score"],
                "scoring_profile": row["scoring_profile"],
                "elapsed_ms": row["elapsed_ms"],
                "judge_model": row["judge_model"],
                "gpu_used": row["gpu_used"],
                "is_winner": row["is_winner"],
                "reject_reason": row["reject_reason"],
                "manifest": manifest_field,
                "created": row["created"].isoformat(),
            }
        )

    contests_list = sorted(
        ({**bucket, "started_at": bucket["started_at"].isoformat()} for bucket in contests.values()),
        key=lambda c: c["started_at"],
        reverse=True,
    )

    return {
        "memory_id": memory_id,
        "variant": variant,
        "contests": contests_list,
    }


@router.post("/memories/search", response_model=MemoryListResponse)
async def search_memories(
    request: MemorySearchRequest,
    user: UserContext = Depends(get_current_user),
):
    """Search memories.

    Results are computed per request — there is no response cache.
    """
    # Secret vault (release-blocking 2026-06-13): include_secrets is
    # root-only and MUST be enforced BEFORE any row is fetched or any
    # result is redacted. If a non-root caller were allowed past this
    # point they could read, or populate, the secret-inclusive result
    # set. Rejecting up front guarantees the vault bucket is reachable
    # only by root. (Duplicated visibility-factory call below stays
    # defense-in-depth.)
    if request.operational and not is_root(user):
        raise HTTPException(
            status_code=403,
            detail="operational (verbatim, unframed) recall requires root",
        )
    if request.include_secrets and not is_root(user):
        raise HTTPException(
            status_code=403,
            detail="include_secrets requires root",
        )
    # V8-O03: a requested recall receipt must be signable BEFORE any row is
    # fetched, so a search that asked for one is never answered without it.
    receipt_key = None
    if request.receipt:
        from mnemos.api.recall_receipts import recall_receipt_signing_key

        receipt_key = recall_receipt_signing_key()
    search_trace_id = uuid4().hex[:8]
    search_started_at = time.monotonic()
    # v6.2 M-2.2.3: validate retrieval profile (unknown → 400). Default
    # = balanced (current behavior); deep enables cross-encoder rerank.
    try:
        search_profile = resolve_profile(request.profile)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    # Per-profile limit cap (spec § Design table): fast=25, balanced=100,
    # deep=200. Server-side hard cap of 500 still applies on top.
    _profile_caps = {
        SearchProfile.FAST: 25,
        SearchProfile.BALANCED: 100,
        SearchProfile.DEEP: 200,
    }
    request_limit = min(request.limit, _profile_caps[search_profile], 500)
    _log_search_phase(search_trace_id, search_started_at, "parse")

    # v3.1.2 Tier 3: pin the namespace to the caller's identity for
    # non-root searches. Previously request.namespace was caller-
    # controlled (a non-root user could search any namespace) and
    # owner_id was never passed at all. Root callers may pass any
    # namespace / owner to support cross-tenant audit.
    if is_root(user):
        search_namespace = request.namespace  # honor caller's request
    else:
        if request.include_archived:
            raise HTTPException(
                status_code=403,
                detail="include_archived requires root",
            )
        # If the caller asked for a different namespace than theirs,
        # reject explicitly — don't silently scope and hide rows.
        if request.namespace and request.namespace != user.namespace:
            raise HTTPException(
                status_code=403,
                detail="cross-namespace search requires root",
            )
        search_namespace = user.namespace

    # No response cache. The per-user search cache was wired to the
    # lifecycle cache, which is hard-wired to ``None`` (there is
    # no Redis in the runtime), so every cache read missed and every
    # cache write went nowhere. The machinery around it was not free:
    # each search read the visibility epoch (a NATS-KV round-trip) and
    # folded it into a 27-field cache key that was then thrown away.
    # That per-search epoch read is gone with the cache it existed to
    # key, and so are the key builder and the read-only epoch accessor
    # that only it used.
    #
    # The visibility epoch is still bumped on visibility-narrowing
    # mutations -- see ``_invalidate_caches_after_mutation`` -- because
    # the MCP principal-context cache subscribes to it.

    backend = _backend_or_503()
    semantic_boosted_order = False
    embedding_degraded = False
    # Q03 (2026-12-11): when the semantic result set is emptied AFTER the
    # relevance floor and/or the OOD gate, the same request retries the
    # lexical (FTS) path once. The retry runs only when the semantic branch
    # actually ran (an embedding existed and ``semantic_search`` did not
    # raise); the pre-filtering zero-row retry and the exception fallback
    # set this to False so FTS is never run twice. When the retry serves
    # rows, ``semantic_fallback_served`` is reported on the response so
    # callers can tell the hits are lexical, not vector.
    semantic_fallback_eligible = False
    semantic_fallback_served = False
    effective_mode = "vector" if request.semantic else "lexical"
    # Root callers can search across namespaces (no namespace pin);
    # non-root callers are pinned. The visibility factory
    # rejects namespace=None for non-root, which the namespace 403
    # check above already prevents reaching.
    #
    # Secret vault (release-blocking 2026-06-13): the DEFAULT path
    # subtracts the vault namespace even for root, so credential-class
    # memories never surface in normal/public/phone search. Fleet
    # agents opt in with include_secrets=true OR by targeting
    # namespace="vault" explicitly. include_secrets is root-only and is
    # rejected at the TOP of this handler (before cache-key build) so a
    # non-root caller can never touch the secret-inclusive cache bucket.
    # The visibility factory below independently clears the vault
    # exclusion only for root callers (defense-in-depth).
    visibility = VisibilityFilter.for_read(
        user,
        namespace=search_namespace,
        include_secrets=bool(request.include_secrets),
        # Vault DISCOVERY (2026-06-19): root/trusted search surfaces vault
        # rows tagged ``vaulted`` (content still redacted unless the
        # caller also passes include_secrets, the retrieve opt-in). Gated
        # on root inside the factory; non-root never sees the vault.
        include_vault=is_root(user),
    )

    # The query is embedded before the transaction opens: the embedder may
    # read the store itself, and a transaction is not held across a model call.
    embedding = None
    if request.semantic:
        embedding = await _get_embedding(request.query)
        _log_search_phase(search_trace_id, search_started_at, "embed")

    async with backend.transactional() as tx:
        await _maybe_set_pg_rls(tx, user)

        async def _fts_fallback() -> list:
            nonlocal effective_mode
            effective_mode = "lexical"
            return await backend.memories.fts_search(
                tx,
                query=request.query,
                limit=request_limit,
                visibility=visibility,
                category=request.category,
                subcategory=request.subcategory,
                tags=request.tags,
                source_provider=request.source_provider,
                source_model=request.source_model,
                source_agent=request.source_agent,
                include_archived=bool(request.include_archived),
                exclude_superseded=bool(request.exclude_superseded or request.current_only),
            )

        if request.semantic:
            if not embedding:
                logger.warning("[VECTOR] Embedding failed, falling back to FTS")
                rows = await _fts_fallback()
                # Replica mode: missing/unreachable embedder endpoint must
                # degrade to lexical search with a clear flag, never crash.
                if is_replica():
                    embedding_degraded = True
            else:
                logger.info(f"[VECTOR] Semantic search: {len(embedding)}-dim vector")
                semantic_trace_kwargs = {}
                if getattr(backend, "supports_pgvector", False):
                    semantic_trace_kwargs = {
                        "search_trace_id": search_trace_id,
                        "search_started_at": search_started_at,
                    }
                semantic_failed = False
                try:
                    # In a savepoint: after a failed statement PostgreSQL
                    # refuses every other one, the lexical fallback included.
                    async with _optional_savepoint(tx):
                        rows = await backend.memories.semantic_search(
                            tx,
                            embedding=embedding,
                            limit=request_limit,
                            visibility=visibility,
                            category=request.category,
                            subcategory=request.subcategory,
                            tags=request.tags,
                            source_provider=request.source_provider,
                            source_model=request.source_model,
                            source_agent=request.source_agent,
                            include_archived=bool(request.include_archived),
                            boost_recency=bool(request.boost_recency),
                            recency_weight=request.recency_weight,
                            exclude_superseded=bool(request.exclude_superseded or request.current_only),
                            **semantic_trace_kwargs,
                        )
                    semantic_boosted_order = bool(request.boost_recency)
                    # The semantic branch ran to completion (no exception,
                    # embedding present). Any empty result set from here on
                    # (floor, OOD gate, or zero rows) may retry FTS once.
                    semantic_fallback_eligible = True
                except Exception as exc:
                    logger.warning(
                        "[VECTOR] semantic search failed for '%s'; falling back to FTS: %s",
                        request.query[:30],
                        exc,
                    )
                    rows = await _fts_fallback()
                    semantic_failed = True
                    semantic_boosted_order = False
                # Review #6 fix (2026-05-23): when semantic search returns
                # zero rows, auto-fall-back to FTS in the same request so
                # callers don't have to retry with semantic=false. Most
                # mnemos rows historically had no embedding row in
                # memory_embeddings (slice 2 backfill incomplete on some
                # deployments); semantic_search filters embedding IS NOT
                # NULL, so multi-term queries against partially-embedded
                # corpora silently returned empty. FTS still hits the
                # FTS5 index regardless of embedding state.
                # Q03 (2026-12-11): the zero-row retry below serves rows
                # directly; the post-gate retry (after the floor/OOD gates)
                # runs only when ``semantic_fallback_eligible`` is still
                # set, which this branch clears by consuming the retry here.
                if not rows and not semantic_failed:
                    logger.info(f"[VECTOR] semantic returned 0 rows for '{request.query[:30]}'; falling back to FTS")
                    rows = await _fts_fallback()
                    semantic_boosted_order = False
                    semantic_fallback_eligible = False
                elif rows and not semantic_failed:
                    # Relevance floor (UAT 2026-06-13). These are genuine
                    # vector rows (not the semantic_failed / 0-row->FTS
                    # fallback paths above, which carry no vector score and
                    # are never filtered). Two steps:
                    #
                    # 1) Stamp each row with a canonical normalized cosine
                    #    similarity (0..1, higher=better) under
                    #    SEMANTIC_SCORE_KEY, converting the backend's raw
                    #    score column via its declared metric. Done HERE —
                    #    not in row_to_memory — so an FTS row's rank/
                    #    rank_score relevance column can never be mistaken
                    #    for a vector score.
                    # 2) Drop hits below the floor. Default floor =
                    #    effective_semantic_floor() unless the caller set
                    #    min_score; min_score=0.0 opts out (legacy top-k).
                    score_col = getattr(backend.memories, "SEMANTIC_SCORE_COLUMN", "rank_score")
                    score_metric = getattr(backend.memories, "SEMANTIC_SCORE_METRIC", METRIC_COSINE_DISTANCE)
                    for r in rows:
                        if isinstance(r, dict):
                            r[SEMANTIC_SCORE_KEY] = score_to_similarity(r.get(score_col), score_metric)
                    floor = request.min_score
                    if floor is None:
                        floor = effective_semantic_floor()
                    floor = max(0.0, min(1.0, float(floor)))
                    if floor > 0.0:
                        before = len(rows)
                        kept = []
                        for r in rows:
                            sim = normalize_similarity(r)
                            # A genuine semantic row whose score is
                            # missing/non-finite is treated as BELOW the
                            # floor — failing closed protects precision
                            # exactly when scoring is broken (ngc-review
                            # finding 2026-06-13).
                            if sim is not None and sim >= floor:
                                kept.append(r)
                        rows = kept
                        if len(rows) != before:
                            logger.info(
                                "[VECTOR] min_score floor=%.3f dropped %d/%d for '%s'",
                                floor,
                                before - len(rows),
                                before,
                                request.query[:30],
                            )
                    # GRAEAE OOD / nonsense-query gate (UAT 2026-06-13 cycle 2).
                    # A scalar floor cannot separate gibberish from weak-valid
                    # queries (bge-m3 cosine baseline overlap). After the
                    # absolute floor, apply a relative margin + lexical-anchor
                    # gate: an ANCHORABLE query whose top hits share NO
                    # significant token AND whose score distribution is FLAT
                    # (low top1-mean margin) is treated as out-of-distribution
                    # and returned EMPTY. Anchored or skewed sets pass
                    # (recall-favoring). min_margin=0.0 (or the env override
                    # set to 0) DISABLES the gate. Runs on the already-floored
                    # `rows`, so it can only shrink an already-precision-cut set.
                    # OOD gate is ON BY DEFAULT (UAT-mandated, recall-first):
                    # empirically 0 false-negatives across 15 genuine queries
                    # (incl. paraphrases) because a lexical anchor OR a skewed
                    # score distribution always keeps the set — only an
                    # UNANCHORED *and* FLAT result set is dropped. Operators
                    # disable it fleet-wide with MNEMOS_SEMANTIC_MARGIN_FLOOR=0
                    # and callers per-request with min_margin=0.0. Resolve via
                    # the SAME sanitizer every path uses so the gate can never
                    # differ between callers (ngc-review 2026-06-13).
                    margin_floor = _resolve_margin_floor(request.min_margin)
                    if rows and ood_gate_enabled() and margin_floor and margin_floor > 0.0:
                        if is_ood_result_set(request.query, rows, margin_floor=margin_floor):
                            # Do NOT log any query-derived value — even a
                            # truncated hash of a short/low-entropy query is
                            # brute-forceable and linkable (ngc-review
                            # 2026-06-13). Counts + floor are enough to reason
                            # about gate behavior; the trace_id correlates the
                            # request.
                            logger.info(
                                "[VECTOR] OOD gate (margin<%.3f, no anchor) emptied %d rows trace=%s",
                                margin_floor,
                                len(rows),
                                search_trace_id,
                            )
                            rows = []
                    # Q03 (2026-12-11): the floor and the OOD gate above can
                    # BOTH empty a semantic result set that the repository
                    # returned as candidates (log: 'min_score floor=0.450
                    # dropped 3/3' / 'OOD gate ... emptied N rows'). Before
                    # this fix the request returned nothing and never tried
                    # the lexical path, so a freshly saved record carrying an
                    # exact rare token (e.g. a made-up identifier like
                    # quokka-zebra-4471) was not found by an exact-token
                    # query although a lexical match exists. Retry the SAME
                    # request's FTS path once here — never a second time (the
                    # pre-filtering zero-row retry and the exception fallback
                    # are excluded via ``semantic_fallback_eligible``). The
                    # floor is NOT lowered and the OOD gate is NOT disabled;
                    # the retry runs after both have decided. When it serves
                    # rows, the response carries ``semantic_fallback_served``
                    # so callers can tell the hits are lexical.
                    if not rows and semantic_fallback_eligible:
                        logger.info(
                            "[VECTOR] floor/OOD gate emptied the semantic set for '%s'; retrying FTS in-request trace=%s",
                            request.query[:30],
                            search_trace_id,
                        )
                        rows = await _fts_fallback()
                        semantic_boosted_order = False
                        if rows:
                            semantic_fallback_served = True
        else:
            rows = await _fts_fallback()

        rows = await _attach_memory_tags(backend, tx, rows)

    _log_search_phase(search_trace_id, search_started_at, "metadata_fetch")
    # Redact-at-retrieval: mask credential spans unless this is a root
    # include_secrets / vault-targeted search. Backstops a vaulted-miss and
    # masks incidental spans before the result set is serialized.
    _redact = _should_redact_secrets(user, include_secrets=bool(request.include_secrets), namespace=search_namespace)
    # Framing is applied as the FINAL pass below (after rerank/decay) so the
    # cross-encoder reranker scores RAW content, not the data-boundary
    # wrapper. ``_row_to_memory`` here only redacts; injection-defense
    # framing is layered on at serialize time.
    _frame = _should_frame_data(user, operational=bool(request.operational))
    # M6 (code-health decisions 2026-10-31): a large result set's redaction
    # pass is offloaded to a worker thread instead of burning the classifier
    # on the event loop; small sets (and marker-clean rows) stay in place.
    memories = await _rows_to_memories(
        rows,
        include_compressed=request.include_compressed,
        redact_secrets=_redact,
    )

    # v6.2 M-2.2.3: cross-encoder rerank for deep profile.
    # Reranker returns [] on breaker-open / error — we keep original
    # order in that case (no hard failure on search path).
    if search_profile is SearchProfile.DEEP and memories:
        try:
            reranker = get_reranker()
            docs = [m.content or "" for m in memories]
            scores = await reranker.rerank(request.query, docs)
            if scores and len(scores) == len(memories):
                indexed = sorted(
                    range(len(memories)),
                    key=lambda i: scores[i],
                    reverse=True,
                )
                memories = [memories[i] for i in indexed]
                logger.info(
                    "[SEARCH] profile=deep reranked n=%d trace=%s",
                    len(memories),
                    search_trace_id,
                )
        except Exception as exc:  # safety net; reranker.rerank should not raise
            logger.warning(
                "[SEARCH] reranker dispatch failed trace=%s err=%s",
                search_trace_id,
                exc,
            )

    # v6.2 M-2.2.4: per-category temporal decay applied AFTER any
    # reranker (deep profile) but BEFORE the response. Decay is
    # cheap (process-local TTL cache + per-row math), so it runs
    # unconditionally when the table exists. Override map from the
    # request overrides per-category half-life or "*" flattens all.
    if memories:
        try:
            decay_table = await load_decay_table(backend)
            if decay_table or request.decay_overrides or any(getattr(m, "superseded_by", None) for m in memories):
                memories = apply_decay(
                    memories,
                    decay_table,
                    overrides=request.decay_overrides,
                    recency_weight=request.recency_weight,
                    preserve_current_order=semantic_boosted_order,
                    exclude_superseded=bool(request.exclude_superseded or request.current_only),
                )
        except Exception:
            logger.exception(
                "[SEARCH] decay application failed trace=%s; returning unsorted",
                search_trace_id,
            )

    # Fire-and-forget recall-frequency bump for the hit set.
    # Doesn't block the response; failure here is logged and ignored
    # (recall counters are observability, not user-content correctness).
    #
    # Scheduled through the lifecycle's tracked-background registry, not a
    # bare ``asyncio.create_task``: a bare task keeps no reference, so the
    # event loop may garbage-collect it mid-flight (the bump silently never
    # lands) and nothing can await it during graceful shutdown.
    if memories:
        hit_ids = [m.id for m in memories]
        _lc._schedule_background(_bump_recall_counters(hit_ids))

    compression_applied = False
    compression_metadata = {}

    # Prompt-injection defense (release-gate 2026-06-13): frame each hit's
    # content as untrusted DATA + quarantine AI-targeting injection
    # meta-instructions, as the LAST transform before serialize so a
    # malicious stored memory cannot steer a consuming agent. Skipped only
    # for the root operational opt-in (verbatim recall). Reranker/decay ran
    # on raw content above; framing here keeps their scoring intact.
    if _frame and memories:
        from mnemos.core.injection_defense import defend as _defend

        for _m in memories:
            _m.content = _defend(_m.content)
            if _m.compressed_content:
                _m.compressed_content = _defend(_m.compressed_content)
            if _m.verbatim_content:
                _m.verbatim_content = _defend(_m.verbatim_content)

    # V8-O03: the receipt is issued over the result set exactly as it is
    # about to be returned: after ranking, decay and content framing, so the
    # hashes are of the ``content`` the caller receives. The receipt also
    # binds the request it answers (scope, filters, limit, retrieval mode)
    # through the normalized request hash, using the effective values the
    # search ran with (the namespace pin, caller-supplied tags, the clamped
    # limit) so a receipt for one request cannot pass as another's.
    receipt = None
    if receipt_key is not None:
        from mnemos.audit.receipts import issue_recall_receipt

        receipt = issue_recall_receipt(
            results=[(m.id, m.content) for m in memories],
            query=request.query,
            principal=str(user.user_id),
            private_key=receipt_key,
            namespace=search_namespace,
            category=request.category,
            tags=list(request.tags) if request.tags else None,
            limit=request_limit,
            mode=effective_mode,
        )

    response = MemoryListResponse(
        count=len(memories),
        memories=memories,
        receipt=receipt,
        request=(
            {
                "namespace": search_namespace,
                "category": request.category,
                "tags": list(request.tags) if request.tags else None,
                "limit": request_limit,
                "mode": effective_mode,
            }
            if receipt is not None
            else None
        ),
        compression_applied=compression_applied,
        compression_metadata=compression_metadata if compression_applied else None,
        embedding_degraded=embedding_degraded or None,
        # Q03 (2026-12-11): True when the semantic result set was emptied by
        # the relevance floor and/or the OOD gate and the SAME request then
        # served lexical (FTS) hits instead. None on every other path, so
        # callers that do not set the flag see the field unchanged.
        semantic_fallback_served=semantic_fallback_served or None,
    )
    _log_search_phase(search_trace_id, search_started_at, "serialize")

    # Roadmap 8.1: recall token accounting (measurement only). Records how
    # many estimated prompt tokens this recall call returned, split by
    # source type, and whether anything was truncated. Pure observation —
    # runs after the response is built and never alters it or its ordering.
    _record_search_token_accounting(memories)

    # No response-cache write: the search cache is gone (see the note
    # above the backend lookup). Search responses are computed per request.

    return response


def _record_search_token_accounting(memories) -> None:
    """Record one search call's token accounting (measurement only).

    Each returned item is attributed to exactly one source bucket by
    :func:`mnemos.core.recall_accounting.split_item_tokens` — the text that
    was actually served — so ``raw``, ``compiled`` and ``compressed`` are
    mutually exclusive and sum to the call's ``total_tokens``. An item that
    carries a compressed variant is counted as ``compressed`` (not also as
    ``raw``), a compiled record as ``compiled``, and a plain memory as
    ``raw``. No item count or token total ever carries text into the
    accounting store — only the integers.
    """
    from mnemos.core.recall_accounting import record_recall_tokens, split_item_tokens

    totals = {"raw": 0, "compiled": 0, "compressed": 0}
    counts = {"raw": 0, "compiled": 0, "compressed": 0}
    for item in memories or []:
        source, tokens = split_item_tokens(item)
        totals[source] += tokens
        counts[source] += 1
    record_recall_tokens(
        tokens_raw=totals["raw"],
        count_raw=counts["raw"],
        tokens_compiled=totals["compiled"],
        count_compiled=counts["compiled"],
        tokens_compressed=totals["compressed"],
        count_compressed=counts["compressed"],
        truncated=False,
        source="search",
    )


@router.post("/memories", response_model=MemoryItem, status_code=201)
async def create_memory(
    request: MemoryCreateRequest,
    response: Response,
    user: UserContext = Depends(get_current_user),
):
    _require_write_allowed()
    if not request.content or not request.content.strip():
        raise HTTPException(status_code=422, detail="Memory content cannot be empty")
    backend = _backend_or_503()
    mem_id = new_memory_id()

    # Only root may create a memory attributed to a different owner
    # or namespace than the caller — closes the ghost-writing
    # vulnerability where any user could set request.owner_id.
    if request.owner_id and request.owner_id != user.user_id and user.role != "root":
        raise HTTPException(status_code=403, detail="owner_id override requires root")
    if request.namespace and request.namespace != user.namespace and user.role != "root":
        raise HTTPException(status_code=403, detail="namespace override requires root")
    owner_id = request.owner_id or user.user_id
    namespace = request.namespace or user.namespace
    permission_mode = _validate_permission_mode(request.permission_mode, default=600)

    # GDPR fence: refuse to insert onto a scope that is mid-deletion
    # (soft_deleted and inside the 30-day grace window). A new memory
    # would otherwise be skipped by the next hard-delete -- it only
    # removes rows with ``deleted_at IS NOT NULL`` -- and would survive
    # even though the request is recorded as complete. Root bypasses the
    # fence so operators can still inject tombstone / restoration rows.
    if user.role != "root":
        await _assert_no_active_deletion(backend, owner_id=owner_id, namespace=namespace)

    # V8-O01: validate and merge the origin BEFORE classification, exactly
    # like the bulk create and both PATCH paths do. The validated block
    # lands under the reserved metadata key ``origin`` and then rides through
    # classification, storage and the signed audit payload like any other
    # metadata. Merging first is not only tidier: the classifier walks every
    # string leaf of the metadata channel, so the origin's own fields are
    # classified here too — a merge after classification (the shape this
    # replaces) left them unclassified on the single create while the other
    # three write paths classified them. A malformed block is a clear 4xx,
    # raised before any persistence or audit write, never silently dropped.
    _meta = {key: value for key, value in (request.metadata or {}).items() if key not in REPLICA_METADATA_KEYS}
    if request.metadata is None and request.source is not None:
        _meta.setdefault("source", request.source)
    try:
        _meta = _merge_validated_origin(_meta, request.origin.model_dump(exclude_none=True) if request.origin else None)
    except OriginValidationError as exc:
        raise _origin_http_error(exc) from exc
    # Citations follow the same rule as the origin: validated here, stored
    # under their reserved metadata key, classified with the rest of the
    # metadata and covered by the signed audit payload.
    try:
        _meta = _merge_validated_citations(_meta, request.citations)
    except CitationValidationError as exc:
        raise _citations_http_error(exc) from exc

    # Secret-vault persisted-text classification (release-blocking 2026-06-14).
    # Classify every text field that will be stored. Any VAULT-class finding in
    # content or verbatim_content moves the row to the vault namespace;
    # incidental spans are recorded for redact-at-retrieval. The metadata
    # handed in already carries the origin, so one input classifies
    # identically through the single create, the bulk create and the PATCH.
    _classified = classify_persisted_text_fields(
        content=request.content,
        verbatim_content=(request.verbatim_content if request.verbatim_content is not None else request.content),
        metadata=_meta,
        namespace=namespace,
        classified_at="ingest",
        memory_id=mem_id,
        principal=user.user_id,
        api_key_id=user.api_key_id,
    )
    _meta = _classified.metadata
    namespace = _classified.namespace

    persisted_metadata = _meta or {"source": request.source}
    metadata_json = json.dumps(persisted_metadata)
    delivery_ids: list[str] = []
    # F-9 (2026-10-31, Fable federation report): generate the embedding
    # BEFORE the transaction opens, exactly like ``bulk_create_memories``
    # does with ``_get_embeddings_batch``. Embedding generation runs the
    # in-process model (50-100 ms on the production host CPU, more on a
    # cold model load) and must not hold a Postgres pool connection or
    # the SQLite global ``asyncio.Lock`` for its duration:
    #
    #   * Postgres: ``backend.transactional()`` pins one pool connection
    #     for the whole transaction. Embedding under the transaction
    #     starves the pool (5 connections / 20 max by default) for the
    #     whole model round trip.
    #   * SQLite: the backend funnels every statement through ONE
    #     connection behind ONE global ``asyncio.Lock`` taken for the
    #     entire transaction. Embedding under the transaction blocks
    #     every other SQLite reader and writer in the process.
    #
    # The embedding is still written CO-TRANSACTIONALLY: the vector is
    # passed inline to ``insert_memory`` so the VECTOR column lands in
    # the same transaction as the row. Moving the *generation* out does
    # not change what is committed.
    #
    # Codex adversarial-review gate (2026-06-05): the embedding
    # generation (_get_embedding) is separated from the DB write
    # (upsert_memory_embedding) so that only embedding-generation
    # errors are silently degraded to NULL. DB write errors (e.g.
    # constraint violation, disk-full, connection loss) MUST
    # propagate and roll back the transaction — no partial-commit
    # NULL vector.
    #
    # Codex adversarial-review gate fix (2026-06-05): the initial
    # gate edit removed the try/except around _get_embedding
    # entirely, which meant embedding-model failures (OOM, model
    # load error, etc.) would abort the entire create_memory tx.
    # Restore the try/except around embedding generation only —
    # upsert_memory_embedding remains outside so DB write errors
    # still propagate.
    try:
        # F2 (adversarial review 2026-06-28): embed the span-redacted
        # content, not raw, so secret text never enters the vector index.
        vec = await _get_embedding(_content_redacted_for_embedding(request.content, _classified))
    except Exception:
        logger.exception(
            "[create_memory] inline embed generation failed for %s; row will be backfilled with embedding later",
            mem_id,
        )
        vec = None
    try:
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            # Classification may have moved the row to the vault namespace, and
            # a deletion may have started since the check above. The scope the
            # row is stored under is checked in the transaction that stores it.
            if user.role != "root":
                await _assert_no_active_deletion(backend, owner_id=owner_id, namespace=namespace, tx=tx)
            dedup = await evaluate_memory_create_dedup(
                backend.memories,
                tx,
                owner_id=owner_id,
                namespace=namespace,
                content=request.content,
                logger=logger,
            )
            if dedup.action == "reject" and dedup.existing_id:
                return JSONResponse(
                    status_code=409,
                    content=duplicate_content_error_body(dedup.existing_id),
                )
            if dedup.action == "merge" and dedup.existing_id:
                row = await backend.memories.bump_recall_and_get_memory(
                    tx,
                    dedup.existing_id,
                    visibility=_read_visibility_for(user, namespace=namespace),
                )
                if row is None:
                    return JSONResponse(
                        status_code=409,
                        content=duplicate_content_error_body(dedup.existing_id),
                    )
                row = await _attach_memory_tags_one(backend, tx, row)
                response.status_code = 200
                # An existing row is served under the same rules as GET.
                return _row_to_memory(
                    row,
                    redact_secrets=_should_redact_secrets_for_row(user, row),
                    frame_data=_should_frame_data(user),
                )
            if vec and not await admit_vector(backend.memories, tx, vec):
                vec = None  # stored without a vector; the backfill embeds it
            # The Postgres trg_memory_version_insert trigger writes
            # version 1 + branch automatically; the SQLite path does
            # not have that trigger today (deferred to v4.2 with
            # branch/version surface).
            # Inline embed via mnemos.runtime.embedder.embed_text — the
            # in-process embedder (architectural decision
            # mem_1779334716543_f8ebd4, 2026-05-21) loads the GGUF model
            # once per worker and returns a 768-dim vector in ~50-100ms
            # on the production host CPU. Failures (empty vec) are swallowed and the
            # row keeps embedding=NULL; the backfill script picks it up
            # on the next pass.
            #
            # F-9 (2026-10-31): the embedding is generated ABOVE, before
            # the transaction was opened, so no pool connection and no
            # SQLite global lock is held while the model runs.
            #
            # CHILD C v2 (2026-06-06): Embedding is now co-transactional —
            # passed inline to insert_memory so the VECTOR column is written
            # in the same tx. upsert_memory_embedding is kept for backfill
            # (scripts) and federation copy_embeddings (F-1.4).
            inserted = await backend.memories.insert_memory(
                tx,
                memory_id=mem_id,
                content=request.content,
                category=request.category,
                subcategory=request.subcategory,
                metadata_json=metadata_json,
                quality_rating=75,
                owner_id=owner_id,
                namespace=namespace,
                permission_mode=permission_mode,
                source_model=request.source_model,
                source_provider=request.source_provider,
                source_session=request.source_session,
                source_agent=request.source_agent,
                verbatim_content=(
                    request.verbatim_content if request.verbatim_content is not None else request.content
                ),
                embedding=vec,
                created=None,
                updated=None,
            )
            if not memory_insert_succeeded(inserted):
                # The id is taken; nothing was written, so nothing that
                # follows may describe or attach to the row that holds it.
                raise DuplicateMemoryError(f"memory id {mem_id} already exists")
            # Which model produced the vector, recorded with it.
            await record_vector_model(backend.memories, tx, mem_id, vec)
            if request.tags:
                await backend.memories.replace_memory_tags(tx, mem_id, request.tags)
            await _write_memory_mutation_audit_entry(
                backend,
                tx,
                op="create",
                memory_id=mem_id,
                content=request.content,
                category=request.category,
                subcategory=request.subcategory,
                metadata=persisted_metadata,
                writer_id=user.user_id,
                embedding=vec,
                actor=getattr(user, "agent_id", None),
            )
            # Same-tx outbox enqueue — preserves the v4.0 contract
            # that webhook_deliveries rows commit atomically with
            # the data write.
            if getattr(backend, "supports_webhooks", False):
                delivery_ids = [
                    intent.delivery_id
                    for intent in await backend.webhooks.dispatch_event(
                        tx,
                        "memory.created",
                        {
                            "memory_id": mem_id,
                            "category": request.category,
                            "subcategory": request.subcategory,
                            "content": _redacted_for_webhook(request.content, _classified.metadata),
                            "owner_id": owner_id,
                            "namespace": namespace,
                        },
                        owner_id=owner_id,
                        namespace=namespace,
                    )
                ]
            else:
                delivery_ids = []
            # Re-fetch the row inside the same tx so the response
            # carries DB-resolved values (created/updated, etc).
            row = await backend.memories.get_memory(
                tx,
                mem_id,
                visibility=_vault_inclusive_read_visibility_for(user, namespace=namespace),
            )
            if row is None:
                raise RuntimeError(f"post-write re-fetch missed just-created memory {mem_id}")
            row = await _attach_memory_tags_one(backend, tx, row)
    except DuplicateMemoryError as e:
        raise HTTPException(status_code=409, detail=str(e)) from e
    except HTTPException:
        raise
    except Exception as e:
        logger.error("memory.create transaction failed for %s: %s", mem_id, e, exc_info=True)
        raise HTTPException(status_code=500, detail="Memory creation failed") from e

    # Schedule HTTP delivery for each enqueued outbox row, after the
    # transaction has committed.
    _schedule_outbox_deliveries(delivery_ids)

    # v4.2 NATS additive emit. Best-effort — silent skip when broker
    # unreachable. Webhooks outbox above is the durable path.
    from mnemos.nats.client import get_node_name as _nats_get_node_name

    safe_ns = safe_subject_segment(namespace)
    await _publish_nats_with_timeout(
        f"mnemos.memory.created.{safe_ns}",
        {
            "memory_id": mem_id,
            "namespace": namespace,
            "category": request.category,
            "source_node": _nats_get_node_name(),
        },
        msg_id=f"{mem_id}.created",
    )

    await _invalidate_caches_after_mutation()
    result = _row_to_memory(row)
    # issue #38: tell the caller whether this just-saved memory is already
    # semantically searchable. `vec` is the inline-embed result computed
    # above; when it's empty the row is durable + ID-retrievable now but
    # won't match semantic search until the backfill worker embeds it.
    # Review-gate fix: on SQLite the inline embedding lands in
    # memories.embedding while semantic_search reads memory_embeddings (only
    # filled by backfill), so an inline vec is NOT yet searchable there —
    # backends advertise this via inline_embedding_searchable (default True).
    inline_searchable = getattr(backend, "inline_embedding_searchable", True)
    result.embedding_status = "ready" if (vec and inline_searchable) else "pending"
    return result


@router.post("/memories/bulk", response_model=BulkCreateResponse, status_code=201)
async def bulk_create_memories(
    request: BulkCreateRequest,
    user: UserContext = Depends(get_current_user),
):
    """Create multiple memories in one request. Per-item errors are collected, not raised."""
    _require_write_allowed()
    backend = _backend_or_503()
    created_ids: list[str] = []
    errors: list[str] = []
    delivery_ids: list[str] = []
    nats_created_events: list[dict] = []
    candidates: list[_BulkCreateCandidate] = []
    for i, mem in enumerate(request.memories):
        if not mem.content.strip():
            errors.append(f"[{i}] content is empty")
            continue
        if mem.owner_id and mem.owner_id != user.user_id and user.role != "root":
            errors.append(f"[{i}] owner_id override requires root")
            continue
        if mem.namespace and mem.namespace != user.namespace and user.role != "root":
            errors.append(f"[{i}] namespace override requires root")
            continue
        try:
            permission_mode = _validate_permission_mode(mem.permission_mode, default=600)
        except HTTPException as exc:
            errors.append(f"[{i}] {exc.detail}")
            continue
        mid = new_memory_id()
        verbatim = mem.verbatim_content if mem.verbatim_content is not None else mem.content
        owner_id = mem.owner_id or user.user_id
        namespace = mem.namespace or user.namespace
        _item_metadata = {key: value for key, value in (mem.metadata or {}).items() if key not in REPLICA_METADATA_KEYS}
        # V8-O01: bulk items accept the same optional ``origin`` as the
        # single create. A malformed block is a per-item error (the bulk
        # route collects errors instead of raising), never a silent drop.
        try:
            _item_metadata = _merge_validated_origin(
                _item_metadata,
                mem.origin.model_dump(exclude_none=True) if mem.origin else None,
            )
        except OriginValidationError as exc:
            errors.append(f"[{i}] {_origin_http_error(exc).detail}")
            continue
        try:
            _item_metadata = _merge_validated_citations(_item_metadata, mem.citations)
        except CitationValidationError as exc:
            errors.append(f"[{i}] {_citations_http_error(exc).detail}")
            continue
        _classified = classify_persisted_text_fields(
            content=mem.content,
            verbatim_content=verbatim,
            metadata=_item_metadata,
            namespace=namespace,
            classified_at="bulk_ingest",
            memory_id=mid,
            principal=user.user_id,
            api_key_id=user.api_key_id,
        )
        item_metadata = _classified.metadata
        namespace = _classified.namespace
        candidates.append(
            _BulkCreateCandidate(
                index=i,
                memory=mem,
                memory_id=mid,
                verbatim=verbatim,
                owner_id=owner_id,
                namespace=namespace,
                metadata=item_metadata,
                permission_mode=permission_mode,
                embedding_content=_content_redacted_for_embedding(mem.content, _classified),
            )
        )

    # CF-09 GDPR fence (MN-05): the single create at POST /v1/memories refuses
    # (409) to write onto a scope whose deletion request is inside its 30-day
    # grace window, but this route inserted straight through. A row landed
    # during grace carries ``deleted_at IS NULL``, so the next sweep cannot see
    # it and the hard-delete phase skips it -- it survives while the request is
    # recorded as ``hard_deleted``. Probe once per DISTINCT (owner_id,
    # namespace) pair (not per item, so a 1000-item batch stays one probe per
    # scope) and refuse the WHOLE batch: a per-item error list would read as
    # "processed" when nothing was accepted. Root keeps the documented
    # tombstone-injection bypass, but only on its own scope.
    write_scopes = {(candidate.owner_id, candidate.namespace) for candidate in candidates}
    unfenced_scopes = {(user.user_id, user.namespace)} if user.role == "root" else set()
    await _assert_no_active_deletion_for_scopes(backend, write_scopes, skip=unfenced_scopes)

    if candidates:
        try:
            embeddings = await _get_embeddings_batch([candidate.embedding_content for candidate in candidates])
        except Exception:
            logger.exception(
                "[bulk_create_memories] batch inline embed generation failed for %d memories; "
                "rows will be backfilled with embeddings later",
                len(candidates),
            )
            embeddings = []
        for candidate, vec in zip(candidates, embeddings):
            candidate.embedding = vec or None
        if len(embeddings) < len(candidates):
            for candidate in candidates[len(embeddings) :]:
                candidate.embedding = None

    if candidates:
        async with _bulk_transaction(backend) as tx:
            await _maybe_set_pg_rls(tx, user)
            # Checked again with the write: embedding the batch takes time, and
            # a deletion may have started in between.
            await _assert_no_active_deletion_for_scopes(backend, write_scopes, skip=unfenced_scopes, tx=tx)
            for candidate in candidates:
                i = candidate.index
                mem = candidate.memory
                mid = candidate.memory_id
                namespace = candidate.namespace
                owner_id = candidate.owner_id
                item_metadata = candidate.metadata
                vec = candidate.embedding
                item_delivery_ids = []
                try:
                    async with _bulk_item_savepoint(tx):
                        if vec is None:
                            logger.warning(
                                "[bulk_create_memories] inline embed generation failed for %s; "
                                "row will be backfilled with embedding later",
                                mid,
                            )
                        dedup = await evaluate_memory_create_dedup(
                            backend.memories,
                            tx,
                            owner_id=owner_id,
                            namespace=namespace,
                            content=mem.content,
                            logger=logger,
                        )
                        if dedup.action == "reject" and dedup.existing_id:
                            errors.append(f"[{i}] duplicate_content: {dedup.existing_id}")
                            continue
                        if dedup.action == "merge" and dedup.existing_id:
                            row = await backend.memories.bump_recall_and_get_memory(
                                tx,
                                dedup.existing_id,
                                visibility=_read_visibility_for(user, namespace=namespace),
                            )
                            if row is None:
                                errors.append(f"[{i}] duplicate_content: {dedup.existing_id}")
                                continue
                            created_ids.append(row["id"])
                            continue
                        if vec and not await admit_vector(backend.memories, tx, vec):
                            vec = None
                        inserted = await backend.memories.insert_memory(
                            tx,
                            memory_id=mid,
                            content=mem.content,
                            category=mem.category,
                            subcategory=mem.subcategory,
                            metadata_json=json.dumps(item_metadata),
                            quality_rating=75,
                            owner_id=owner_id,
                            namespace=namespace,
                            permission_mode=candidate.permission_mode,
                            source_model=mem.source_model,
                            source_provider=mem.source_provider,
                            source_session=mem.source_session,
                            source_agent=mem.source_agent,
                            verbatim_content=candidate.verbatim,
                            embedding=vec,
                            created=None,
                            updated=None,
                        )
                        if not memory_insert_succeeded(inserted):
                            raise DuplicateMemoryError(f"memory id {mid} already exists")
                        if mem.tags:
                            await backend.memories.replace_memory_tags(tx, mid, mem.tags)
                        if vec:
                            await backend.memories.upsert_memory_embedding(tx, mid, vec)
                            await record_vector_model(backend.memories, tx, mid, vec)
                        await _write_memory_mutation_audit_entry(
                            backend,
                            tx,
                            op="create",
                            memory_id=mid,
                            content=mem.content,
                            category=mem.category,
                            subcategory=mem.subcategory,
                            metadata=item_metadata,
                            writer_id=user.user_id,
                            embedding=vec,
                            actor=getattr(user, "agent_id", None),
                        )
                        if getattr(backend, "supports_webhooks", False):
                            item_delivery_ids = [
                                intent.delivery_id
                                for intent in await backend.webhooks.dispatch_event(
                                    tx,
                                    "memory.created",
                                    {
                                        "memory_id": mid,
                                        "category": mem.category,
                                        "subcategory": mem.subcategory,
                                        "content": _redacted_for_webhook(mem.content, item_metadata),
                                        "owner_id": owner_id,
                                        "namespace": namespace,
                                    },
                                    owner_id=owner_id,
                                    namespace=namespace,
                                )
                            ]
                        else:
                            item_delivery_ids = []
                except _BulkTransactionEnded:
                    # The items already processed are gone with the transaction.
                    raise
                except Exception as e:
                    errors.append(f"[{i}] {e}")
                    continue
                created_ids.append(mid)
                nats_created_events.append(
                    {
                        "memory_id": mid,
                        "namespace": namespace,
                        "category": mem.category,
                    }
                )
                delivery_ids.extend(item_delivery_ids)
    _schedule_outbox_deliveries(delivery_ids)
    from mnemos.nats.client import get_node_name as _nats_get_node_name

    source_node = _nats_get_node_name()
    await _publish_bulk_created_events(nats_created_events, source_node)
    await _invalidate_caches_after_mutation()
    return BulkCreateResponse(created=len(created_ids), memory_ids=created_ids, errors=errors)


@router.post("/memories/{memory_id}/supersede", response_model=MemoryItem)
async def supersede_memory(
    memory_id: str,
    request: MemorySupersessionRequest,
    user: UserContext = Depends(get_current_user),
):
    _require_write_allowed()
    return await _change_memory_supersession(memory_id, user, request)


@router.delete("/memories/{memory_id}/supersede", response_model=MemoryItem)
async def unsupersede_memory(memory_id: str, user: UserContext = Depends(get_current_user)):
    _require_write_allowed()
    return await _change_memory_supersession(memory_id, user, None)


async def _change_memory_supersession(memory_id, user, request):
    from mnemos.nats import publish_event
    from mnemos.persistence.supersession import (
        SupersessionConflict,
        SupersessionForbidden,
        SupersessionHistoryConflict,
        SupersessionNotFound,
    )

    backend = _backend_or_503()
    visibility = _mutation_visibility_for(user, namespace=None if is_root(user) else user.namespace)
    delivery_ids = []
    event = None
    try:
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            if request is None:
                row, changed = await backend.memories.clear_supersession(
                    tx,
                    memory_id,
                    user.user_id,
                    visibility=visibility,
                )
            else:
                row, changed = await backend.memories.supersede_memory(
                    tx,
                    memory_id,
                    request.superseded_by,
                    request.reason,
                    user.user_id,
                    visibility=visibility,
                )
            if changed:
                await _write_memory_mutation_audit_entry(
                    backend,
                    tx,
                    op="update",
                    memory_id=memory_id,
                    content=row["content"],
                    category=row["category"],
                    subcategory=row["subcategory"],
                    metadata=_metadata_for_audit(row["metadata"]),
                    writer_id=user.user_id,
                    actor=getattr(user, "agent_id", None),
                )
            if changed and request is not None:
                event = {
                    "memory_id": memory_id,
                    "superseded_by": request.superseded_by,
                    "namespace": row["namespace"],
                    "owner_id": row["owner_id"],
                }
                if backend.supports_webhooks:
                    delivery_ids = [
                        intent.delivery_id
                        for intent in await backend.webhooks.dispatch_event(
                            tx,
                            "memory.superseded",
                            event,
                            owner_id=row["owner_id"],
                            namespace=row["namespace"],
                        )
                    ]
            row = await _attach_memory_tags_one(backend, tx, row)
    except SupersessionNotFound as exc:
        raise HTTPException(404, f"Memory {exc} not found") from exc
    except SupersessionForbidden as exc:
        raise HTTPException(403, "Supersession requires write access in the same namespace") from exc
    except SupersessionConflict as exc:
        raise HTTPException(409, "Supersession would create a cycle") from exc
    except SupersessionHistoryConflict as exc:
        raise HTTPException(409, "The version history changed during the request; try again") from exc
    except StoredMetadataError as exc:
        raise HTTPException(422, f"Stored metadata could not be read: {exc}") from exc
    _schedule_outbox_deliveries(delivery_ids)
    if event is not None:
        await publish_event(f"mnemos.memory.superseded.{safe_subject_segment(row['namespace'])}", event)
    return _row_to_memory(row, redact_secrets=True, frame_data=True)


def _writes_own_scope_as_root(user: UserContext, owner_id: str) -> bool:
    """Root may write to its own scope while a deletion request is active on it."""
    return is_root(user) and owner_id == user.user_id


def _request_text_is_vaulted(memory_id: str, request: MemoryUpdateRequest, user: UserContext) -> bool:
    """Whether the fields a PATCH supplies would by themselves move the row to the vault."""
    metadata = dict(request.metadata or {})
    if request.origin is not None:
        metadata["origin"] = request.origin.model_dump(exclude_none=True)
    if request.citations is not None:
        metadata["citations"] = request.citations
    return classify_persisted_text_fields(
        content=request.content,
        verbatim_content=request.verbatim_content,
        metadata=metadata,
        namespace=user.namespace,
        classified_at="patch",
        memory_id=memory_id,
    ).vaulted


@router.patch("/memories/{memory_id}", response_model=MemoryItem)
async def update_memory(
    memory_id: str,
    request: MemoryUpdateRequest,
    user: UserContext = Depends(get_current_user),
):
    """Partially update a memory (content, category, subcategory, metadata)."""
    _require_write_allowed()
    backend = _backend_or_503()
    updates: dict = {}
    if request.content is not None:
        if not request.content.strip():
            raise HTTPException(status_code=422, detail="Memory content cannot be empty")
        updates["content"] = request.content
        # Q03 observation (2026-12-11): a content PATCH used to leave
        # ``verbatim_content`` holding the PRE-update text while ``content``
        # moved on — no engine refreshes the column (no trigger does either),
        # so every read that surfaces ``verbatim_content`` (get_memory, the
        # search frame pass) showed the old text beside the new content.
        # Apply the create-path convention here: ``verbatim_content`` is the
        # caller-supplied original when the PATCH carries one explicitly,
        # otherwise it tracks the new content. An explicit
        # ``verbatim_content`` in the same request still wins (set below).
        updates["verbatim_content"] = request.content
    if request.category is not None:
        updates["category"] = request.category
    if request.subcategory is not None:
        updates["subcategory"] = request.subcategory
    if request.verbatim_content is not None:
        updates["verbatim_content"] = request.verbatim_content
    if request.permission_mode is not None:
        updates["permission_mode"] = _validate_permission_mode(request.permission_mode)
    # V8-O01: an origin PATCH routes through the shared validator and lands
    # under the reserved metadata key ``origin``. A malformed block is a
    # clear 422 here — never a silent drop. A metadata PATCH that tried to
    # carry ``origin`` itself was already refused at request parse time
    # (``MemoryUpdateRequest`` rejects a reserved key of a different shape),
    # so the merge below can only ever see a validated block.
    origin_block = None
    if request.origin is not None:
        try:
            origin_block = validate_origin(request.origin.model_dump(exclude_none=True))
        except OriginValidationError as exc:
            raise _origin_http_error(exc) from exc
    replace_tags = request.tags is not None
    # A text, metadata or origin update rewrites the stored metadata object:
    # the classifier re-derives its markers from the text, and the column is
    # written whole. The object is built in the transaction below, from the
    # row itself, so the keys the server maintains stay on it.
    _text_patch = request.content is not None or request.verbatim_content is not None
    # ``citations`` given (a list, possibly empty) replaces the stored list.
    # The request model already validated it; the merge below validates again.
    citations_patch = request.citations
    _writes_metadata = (
        _text_patch or request.metadata is not None or origin_block is not None or citations_patch is not None
    )
    if not updates and not replace_tags and not _writes_metadata:
        raise HTTPException(status_code=422, detail="No fields to update")

    # Authorization + mutation in a single repository call: the
    # visibility predicate folds into the UPDATE … RETURNING, so a
    # concurrent admin/repair changing ownership between auth check
    # and write cannot complete the update. Same TOCTOU-safe shape
    # as the legacy handler.
    visibility = _mutation_visibility_for(
        user,
        namespace=None if is_root(user) else user.namespace,
    )
    delivery_ids: list[str] = []
    # CROSS-T02: the committed content revision captured inside the update
    # transaction below; the post-commit vector write is fenced on it.
    committed_revision: str | None = None
    vector_cleared = False
    # A credential record in the request moves the row to the vault namespace.
    # That namespace of the row's owner must accept writes, like the target of
    # a create. A deletion takes its scope lock before its row locks, so the
    # owner is read first and the scope is checked before the row is held.
    vault_owner: str | None = None
    if _writes_metadata and _request_text_is_vaulted(memory_id, request, user):
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            current = await backend.memories.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
            if current is not None:
                vault_owner = current.get("owner_id")
    checked_owner: str | None = None
    try:
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            if vault_owner is not None and not _writes_own_scope_as_root(user, vault_owner):
                await _assert_no_active_deletion(backend, owner_id=vault_owner, namespace=VAULT_NAMESPACE, tx=tx)
                checked_owner = vault_owner
            if _writes_metadata or not is_root(user):
                # One row read per transaction: the metadata this UPDATE
                # writes starts from the row's own stored object. The row is
                # held until the transaction ends, so a concurrent writer of
                # the same object cannot be overwritten with a stale copy.
                existing = await backend.memories.get_memory(
                    tx,
                    memory_id,
                    visibility=visibility,
                    include_archived=True,
                    for_update=True,
                )
                if existing is None:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Memory {memory_id} not found",
                    )
                if existing.get("archived_at") or holds_only_placeholder(existing, memory_id):
                    # Archived, with or without the placeholder: restoring the
                    # archive entry later would replace the text, metadata,
                    # citations or origin written here.
                    raise HTTPException(
                        status_code=409,
                        detail=f"Memory {memory_id} is archived. Restore it before making changes.",
                    )
            if _writes_metadata:
                # The caller's keys are replaced by a metadata argument and
                # left alone without one. The keys the server maintains (the
                # preserved MIF fields, the origin, the supersession and
                # consolidation records) keep their stored value either way;
                # see ``mnemos.core.server_metadata``. Stored metadata that is
                # not a JSON object is refused with nothing written.
                _metadata = metadata_for_update(existing.get("metadata"), request.metadata)
                if origin_block is not None and request.metadata is not None and not _text_patch:
                    # V8-O01: an origin write that also carries metadata, and
                    # no text, merges the caller's keys onto the stored
                    # object: the stored keys the patch does not repeat
                    # survive.
                    _metadata = {**metadata_for_update(existing.get("metadata"), None), **_metadata}
                if origin_block is not None:
                    # V8-O01: the origin argument is the path that sets the
                    # reserved ``origin`` key, validated again where it is
                    # merged.
                    _metadata = origin_metadata_update(_metadata, origin_block)
                if citations_patch is not None:
                    try:
                        _metadata = _merge_validated_citations(_metadata, citations_patch)
                    except CitationValidationError as exc:
                        raise _citations_http_error(exc) from exc
                # The row is classified as it will read after this PATCH: the
                # text and metadata the request supplies, and the stored value
                # of whatever it leaves out. Recorded spans follow identical
                # text alongside the current classification. The same atomic
                # UPDATE records any move to the vault and keeps the row's
                # previous namespace as its original namespace.
                _classified = classify_persisted_text_fields(
                    content=updates.get("content", existing["content"]),
                    verbatim_content=updates.get("verbatim_content", existing.get("verbatim_content")),
                    compressed_content=existing.get("compressed_content"),
                    metadata=_metadata,
                    namespace=existing.get("namespace") or user.namespace,
                    classified_at="patch",
                    memory_id=memory_id,
                    principal=user.user_id,
                    api_key_id=user.api_key_id,
                    previous_row=existing,
                )
                if _classified.vaulted:
                    updates["namespace"] = _classified.namespace
                    # Only a row that enters the vault is a new row of that
                    # scope. The check was made above unless the stored fields,
                    # not the request, are what the classifier acted on.
                    row_owner = existing.get("owner_id")
                    if (
                        existing.get("namespace") != VAULT_NAMESPACE
                        and row_owner is not None
                        and row_owner != checked_owner
                        and not _writes_own_scope_as_root(user, row_owner)
                    ):
                        await _assert_no_active_deletion(backend, owner_id=row_owner, namespace=VAULT_NAMESPACE, tx=tx)
                # A designation the text alone would not earn, such as one a
                # trusted restore put back, stays with the row.
                updates["metadata"] = json.dumps(
                    with_vault_designation(
                        _classified.metadata, updates.get("namespace", existing.get("namespace")), existing
                    )
                )
            if updates:
                try:
                    row = await backend.memories.update_memory(
                        tx,
                        memory_id,
                        visibility=visibility,
                        fields=updates,
                    )
                except asyncpg.PostgresError as exc:
                    handle_trigger_pgerror(exc)
            else:
                row = None
            if updates and not row:
                raise HTTPException(
                    status_code=404,
                    detail=f"Memory {memory_id} not found",
                )
            if updates.get("namespace") == VAULT_NAMESPACE:
                row = await backend.memories.get_memory(
                    tx,
                    memory_id,
                    visibility=_vault_inclusive_read_visibility_for(user, namespace=VAULT_NAMESPACE),
                )
                if row is None:
                    raise RuntimeError(f"post-write re-fetch missed just-vaulted memory {memory_id}")
            if replace_tags:
                replaced = await backend.memories.replace_memory_tags(
                    tx,
                    memory_id,
                    request.tags or [],
                    visibility=None if updates else visibility,
                )
                if not replaced:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Memory {memory_id} not found",
                    )
                if not updates:
                    row = await backend.memories.get_memory(
                        tx,
                        memory_id,
                        visibility=visibility,
                        include_archived=is_root(user),
                    )
                    if row is None:
                        raise HTTPException(
                            status_code=404,
                            detail=f"Memory {memory_id} not found",
                        )
            row = await _attach_memory_tags_one(backend, tx, row)
            if updates and request.content is not None and row is not None:
                # CROSS-T02: capture the revision this UPDATE commits.
                # Every backend projects ``content_hash`` on the returned
                # post-write row image (see the ``MemoryRepository.update_memory``
                # ABC contract): on SQLite / Postgres / Oracle / Db2 it is part
                # of the shared ``MEMORY_COLS`` / ``RETURNING`` projection, and
                # on MySQL / MariaDB ``update_memory`` reads the committed hash
                # back in the same transaction and injects it (their
                # ``get_memory`` SELECT list omits the column). So the row is
                # the single source of truth — the stored value, never a
                # recompute from content.
                committed_revision = row.get("content_hash")
                if committed_revision is not None:
                    committed_revision = str(committed_revision)
                else:
                    # Defensive fallback (review round 2): every implemented
                    # backend projects the column, but if a future backend
                    # ever returns a row image without it, read the committed
                    # revision inside THIS SAME transaction via the ABC
                    # method added for this purpose — never leave the fence
                    # without a revision.
                    committed_revision = await backend.memories.fetch_memory_content_revision(tx, memory_id)
                    if committed_revision is not None:
                        committed_revision = str(committed_revision)
                if committed_revision is not None:
                    # The stored vector describes the replaced text. It is
                    # removed with that text, so a refresh that fails below
                    # leaves a row the backfill selects.
                    if await _clear_memory_embedding(backend, tx, memory_id, expected_revision=committed_revision):
                        row["embedding"] = None
                        vector_cleared = True
            if updates:
                await _write_memory_mutation_audit_entry(
                    backend,
                    tx,
                    op="update",
                    memory_id=memory_id,
                    content=row["content"],
                    category=row["category"],
                    subcategory=row["subcategory"],
                    metadata=_metadata_for_audit(row["metadata"]),
                    writer_id=user.user_id,
                    embedding=row.get("embedding"),
                    actor=getattr(user, "agent_id", None),
                )
            if updates and getattr(backend, "supports_webhooks", False):
                delivery_ids = [
                    intent.delivery_id
                    for intent in await backend.webhooks.dispatch_event(
                        tx,
                        "memory.updated",
                        {
                            "memory_id": memory_id,
                            "category": row["category"],
                            "subcategory": row["subcategory"],
                            "content": redact_transfer_field(row, "content"),
                            "owner_id": row["owner_id"],
                            "namespace": row["namespace"],
                        },
                        owner_id=row["owner_id"],
                        namespace=row["namespace"],
                    )
                ]
            else:
                delivery_ids = []
    except HTTPException:
        raise
    except StoredMetadataError as exc:
        # The row's stored metadata could not be read as a JSON object (a
        # text column that is not object text, an empty string, a scalar).
        # Refuse the write with a clear 4xx and nothing persisted: reading
        # it as empty metadata would drop every other key on the UPDATE.
        raise HTTPException(
            status_code=422,
            detail=f"stored {exc.field} could not be read for merge: {exc}",
        ) from exc
    _schedule_outbox_deliveries(delivery_ids)
    # NG-MN-13: a content PATCH must refresh the stored vector. The
    # embedding is computed AFTER the update commits (outside the
    # transaction, like create) so the model round trip holds no pool
    # connection and no SQLite global lock. Metadata/tags-only PATCHes
    # skip this entirely. On embedder failure the helper clears the
    # stale vector (NULL) with a WARNING so the backfill re-embeds.
    reembed_text: str | None = None
    reembedded: bool | None = None
    if updates and request.content is not None:
        reembed_text = row["content"]
    if reembed_text is not None and committed_revision is None:
        # CROSS-T02: the content PATCH committed, but the post-write row
        # image exposed no readable content_hash revision (e.g. a legacy
        # NULL-hash row or an unexpected backend row shape). The fenced
        # vector write is therefore skipped — do not leave the stale
        # vector invisible.
        logger.warning(
            "[update_memory] post-PATCH re-embed skipped for %s: no committed "
            "content revision could be read; the stale vector is left for the "
            "backfill to recover",
            memory_id,
        )
    elif reembed_text is not None:
        # F2 (adversarial review 2026-06-28): embed the span-redacted
        # content, not raw, so secret text never enters the vector index.
        # ``_classified`` only exists when content/verbatim was patched;
        # reembed_text is only set in that same case, so it is bound here.
        # CROSS-T02: fence the vector write by the committed content
        # revision captured from the ``update_memory`` post-write row
        # image (``committed_revision``), so a slower older re-embed,
        # an older failure, or a delete/recreate during embedding cannot
        # land a stale vector on the live row.
        reembedded = await _reembed_memory_after_patch(
            backend,
            memory_id,
            embed_text=_content_redacted_for_embedding(reembed_text, _classified),
            expected_revision=committed_revision,
            already_cleared=vector_cleared,
        )
    try:
        updated_at = row["updated"]
    except (KeyError, TypeError):
        updated_at = None
    if hasattr(updated_at, "isoformat"):
        updated_suffix = updated_at.isoformat()
    else:
        updated_suffix = str(int(time.time() * 1000))
    namespace = row["namespace"]
    from mnemos.nats import publish_event as _nats_publish_event
    from mnemos.nats.client import get_node_name as _nats_get_node_name

    if updates:
        safe_ns = safe_subject_segment(namespace)
        await _nats_publish_event(
            f"mnemos.memory.updated.{safe_ns}",
            {
                "memory_id": memory_id,
                "namespace": namespace,
                "category": row["category"],
                "source_node": _nats_get_node_name(),
            },
            msg_id=f"{memory_id}.updated.{updated_suffix}",
        )
    await _invalidate_caches_after_mutation()
    # M2: the PATCH response returns the live row, so it goes through the same
    # redact-at-retrieval gate as GET. Without this the caller that planted a
    # marker could also read the credential back out of its own response.
    result = _row_to_memory(
        row,
        redact_secrets=_should_redact_secrets(user, namespace=row.get("namespace")),
        frame_data=_should_frame_data(user),
    )
    if reembed_text is not None:
        # The row image predates the refresh. None: the state is not known here.
        result.embedding_status = None if reembedded is None else ("ready" if reembedded else "pending")
    return result


@router.delete("/memories/{memory_id}", status_code=204)
async def delete_memory(
    memory_id: str,
    user: UserContext = Depends(get_current_user),
):
    """Delete a memory by ID."""
    _require_write_allowed()
    backend = _backend_or_503()
    # Mutation visibility: non-root pinned to (owner_id, namespace);
    # root sees everything. Closes the cross-namespace deletion path
    # where a namespace-A user could delete a namespace-B row under
    # the same owner_id.
    visibility = _mutation_visibility_for(
        user,
        namespace=None if is_root(user) else user.namespace,
    )
    delivery_ids: list[str] = []
    try:
        async with backend.transactional() as tx:
            await _maybe_set_pg_rls(tx, user)
            from mnemos.workers.audit_sealer import audit_chain_enabled
            from mnemos.audit.route_helper import fetch_audit_snapshot

            audit_snapshot = await fetch_audit_snapshot(tx, memory_id) if audit_chain_enabled() else None
            try:
                row = await backend.memories.delete_memory(
                    tx,
                    memory_id,
                    visibility=visibility,
                    requested_by=user.user_id,
                    requested_at=None,
                    request_kind="admin_purge",
                    reason=None,
                    source=["api.delete_memory"],
                )
            except MemoryReferencedError as exc:
                named = f": {', '.join(exc.referrers[:5])}" if is_root(user) else ""
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"Memory {memory_id} cannot be deleted while {len(exc.referrers)} "
                        f"memories are consolidated into it{named}. Revert the consolidation or delete them first."
                    ),
                ) from None
            except asyncpg.PostgresError as exc:
                handle_trigger_pgerror(exc)
            if not row:
                raise HTTPException(
                    status_code=404,
                    detail=f"Memory {memory_id} not found",
                )
            await _write_memory_mutation_audit_entry(
                backend,
                tx,
                op="delete",
                memory_id=memory_id,
                content=row["content"],
                category=row["category"],
                subcategory=row["subcategory"],
                metadata=_metadata_for_audit(audit_snapshot["metadata"]) if audit_snapshot else None,
                writer_id=user.user_id,
                embedding=audit_snapshot.get("embedding") if audit_snapshot else None,
                access=audit_snapshot,
                actor=getattr(user, "agent_id", None),
            )
            if getattr(backend, "supports_webhooks", False):
                delivery_ids = [
                    intent.delivery_id
                    for intent in await backend.webhooks.dispatch_event(
                        tx,
                        "memory.deleted",
                        {
                            "memory_id": row["id"],
                            "category": row["category"],
                            "subcategory": row["subcategory"],
                            "content": redact_transfer_field(row, "content"),
                            "owner_id": row["owner_id"],
                            "namespace": row["namespace"],
                        },
                        owner_id=row["owner_id"],
                        namespace=row["namespace"],
                    )
                ]
            else:
                delivery_ids = []
    except HTTPException:
        raise
    _schedule_outbox_deliveries(delivery_ids)
    namespace = row["namespace"]
    from mnemos.nats import publish_event as _nats_publish_event
    from mnemos.nats.client import get_node_name as _nats_get_node_name

    safe_ns = safe_subject_segment(namespace)
    await _nats_publish_event(
        f"mnemos.memory.deleted.{safe_ns}",
        {
            "memory_id": row["id"],
            "namespace": namespace,
            "category": row["category"],
            "source_node": _nats_get_node_name(),
        },
        msg_id=f"{row['id']}.deleted",
    )
    await _invalidate_caches_after_mutation()


@router.post("/memories/rehydrate", response_model=RehydrationResponse)
async def rehydrate_memories(
    request: RehydrationRequest,
    user: UserContext = Depends(get_current_user),
):
    """Return memories optimized for Claude context injection (Phase 5).

    Prompt-injection defense (release-gate 2026-06-13): rehydrate is THE
    canonical "inject memories into an agent's context" path, so it is
    ALWAYS defended -- there is deliberately NO operational/verbatim opt-in
    here (unlike search/list/get): handing an agent unframed, un-quarantined
    recall as context is exactly the steer-the-agent risk this gate exists
    to close. Each memory is injection-quarantined and the whole blob is
    framed as untrusted DATA. Trusted callers needing verbatim operational
    recall use search/get with operational=true instead.
    """
    _require_write_allowed()
    require_postgres_pool_or_503(route_label="POST /v1/memories/rehydrate")
    # Same v3.1.2 Tier 3 pinning as /memories/search — rehydrate is a
    # read path for the caller's own corpus.
    rehydrate_owner_id = None if is_root(user) else user.user_id
    rehydrate_namespace = None if is_root(user) else user.namespace

    # v3.2 compression-in-hot-paths: rehydrate is the canonical
    # "fit memories into a token budget" path, so it benefits most
    # from preferring the contest winner variant over the raw content.
    # Fallback chain: contest winner -> raw content.
    #
    # Inlined here (rather than routed through _fts_fetch) because
    # the JOIN shape is rehydrate-specific: one-to-one with
    # memory_compressed_variants, COALESCE chosen in SELECT. The
    # shared helper doesn't need the complexity.
    #
    # We also track `compression_applied` for the response: true
    # iff at least one row returned a variant-compressed form.
    clean_query = request.query.strip()
    sql_conditions = [
        "to_tsvector('english', m.content) @@ plainto_tsquery('english', $1)",
        "m.deleted_at IS NULL",
        "m.archived_at IS NULL",
        unmarked_vault_sql("m.metadata", dialect="postgres"),
    ]
    sql_params: list = [clean_query, request.limit]
    idx = 3
    if rehydrate_owner_id is not None:
        # Slice 2.1: full v1_multiuser-mirror visibility predicate
        # (owner / federation / world-readable / group-readable),
        # aliased to the JOIN's `m.` table reference. Same predicate
        # as list/get/search so a memory visible there is visible
        # via /memories/rehydrate.
        from mnemos.core.visibility import read_visibility_predicate

        clause, vis_params = read_visibility_predicate(
            rehydrate_owner_id,
            list(user.group_ids),
            idx,
            table_alias="m",
        )
        sql_conditions.append(clause)
        sql_params.extend(vis_params)
        idx += len(vis_params)
    if rehydrate_namespace is not None:
        sql_conditions.append(f"m.namespace=${idx}")
        sql_params.append(rehydrate_namespace)
        idx += 1
    if request.category is not None:
        sql_conditions.append(f"m.category=${idx}")
        sql_params.append(request.category)
        idx += 1
    # Secret vault (release-blocking 2026-06-13): rehydrate enumerates the
    # corpus into a Claude context window — it has NO include_secrets opt-in,
    # so the vault namespace is excluded for EVERYONE (incl. root, whose
    # rehydrate_namespace is None / unpinned). Parameterized to avoid any
    # SQL-interpolation precedent (ngc-review 2026-06-13). NULL-safe so
    # legitimate NULL-namespace rows (never secret — vault rows always carry
    # the non-NULL "vault" namespace) are preserved, not dropped by SQL
    # three-valued logic (ngc-review 2026-06-13 round 4).
    sql_conditions.append(f"(m.namespace IS NULL OR m.namespace <> ${idx})")
    sql_params.append(VAULT_NAMESPACE)
    idx += 1

    where_sql = " AND ".join(sql_conditions)
    sql = (
        "SELECT m.id, m.category, m.created, m.quality_rating, m.metadata, m.verbatim_content, "
        "       m.content AS raw_content, "
        "       m.compressed_content AS stored_compressed_content, "
        "       v.compressed_content AS compressed_content, "
        "       v.compressed_content IS NOT NULL AS variant_used, "
        "       ts_rank(to_tsvector('english', m.content), "
        "               plainto_tsquery('english', $1)) AS rank "
        "FROM memories m "
        "LEFT JOIN memory_compressed_variants v ON v.memory_id = m.id "
        f"WHERE {where_sql} "
        "ORDER BY rank DESC LIMIT $2"
    )

    pool = require_postgres_pool_or_503(route_label="POST /v1/memories/rehydrate")
    async with pool.acquire() as conn:
        async with _rls_context(conn, user):
            rows = await conn.fetch(sql, *sql_params)

    if not rows:
        # Roadmap 8.1: an empty budget-limited recall is still a measured
        # call (zero tokens, zero truncation).
        from mnemos.core.recall_accounting import record_recall_tokens

        record_recall_tokens(total_tokens=0, truncated=False, source="rehydrate")
        return RehydrationResponse(
            context="",
            tokens_used=0,
            original_tokens=0,
            compression_ratio=1.0,
            quality_score=100,
            memories_included=0,
            compression_applied=False,
        )
    context_parts = []
    raw_size = 0
    variant_hits = 0
    from mnemos.core.secret_detection import redact_content
    from mnemos.core.injection_defense import quarantine_injections as _quarantine, frame_untrusted as _frame
    from mnemos.core.recall_accounting import count_tokens, record_recall_tokens

    # Roadmap 8.1: recall token accounting (measurement only). The rehydrate
    # path picks the compressed variant in place of the raw body when one
    # exists, so the tokens returned are attributed to compressed when the
    # variant won and to raw when the raw body was served.
    rehydrate_tokens_raw = 0
    rehydrate_tokens_compressed = 0
    rehydrate_count_raw = 0
    rehydrate_count_compressed = 0

    for row in rows:
        # Prefer contest winner (variant_used=True), else raw.
        raw, variant = row["raw_content"], row["compressed_content"]
        effective = redact_transfer_field(
            {**dict(row), "content": raw}, "compressed_content" if variant else "content"
        )
        raw_size += len(row["raw_content"] or "")
        if row["variant_used"]:
            variant_hits += 1
        # Redact-at-retrieval: rehydrate has no include_secrets opt-in, so
        # any credential span (vaulted-miss or incidental) is masked before
        # it enters the Claude context blob.
        # Prompt-injection defense (release-gate 2026-06-13): rehydrate is
        # THE canonical inject-into-agent-context path, so neutralize any
        # AI-targeting injection meta-instruction in each memory before it
        # enters the context blob. Legit operational prose passes through.
        effective = _quarantine(effective)
        created_str = row["created"].strftime("%Y-%m-%d") if row["created"] else "unknown"
        part = f"[{redact_content(row['category'])} / {created_str}]\n{effective[:2000]}"
        if row["variant_used"]:
            rehydrate_tokens_compressed += count_tokens(part)
            rehydrate_count_compressed += 1
        else:
            rehydrate_tokens_raw += count_tokens(part)
            rehydrate_count_raw += 1
        context_parts.append(part)
    combined_context = "\n\n---\n\n".join(context_parts)
    # Wrap the whole rehydrated blob in an untrusted-data boundary so the
    # consuming agent treats injected memories as reference DATA.
    combined_context = _frame(combined_context)
    original_tokens = int(len(combined_context) / 4)

    tokens_used = min(original_tokens, request.budget_tokens) if request.budget_tokens else original_tokens
    compression_applied = variant_hits > 0
    # Only report a non-1.0 ratio when variants were actually used;
    # otherwise the context size is dominated by category/date
    # prefixes added by the rehydrator and the "ratio" is misleading.
    if compression_applied and raw_size > 0:
        compression_ratio = len(combined_context) / raw_size
    else:
        compression_ratio = 1.0

    # Roadmap 8.1: record the rehydrate call's token accounting. The raw
    # and compressed buckets are mutually exclusive — each row's variant
    # wins or its raw body is served — and each bucket counts the part
    # text it contributed (the per-row prefix plus the returned body), so
    # the sum is the measured cost of what the context was built from;
    # ``truncated`` is true when the token budget clipped the result.
    record_recall_tokens(
        tokens_raw=rehydrate_tokens_raw,
        count_raw=rehydrate_count_raw,
        tokens_compiled=0,
        count_compiled=0,
        tokens_compressed=rehydrate_tokens_compressed,
        count_compressed=rehydrate_count_compressed,
        truncated=bool(request.budget_tokens) and tokens_used < original_tokens,
        source="rehydrate",
    )
    logger.info(
        f"[REHYDRATE] query='{request.query[:30]}' | memories={len(rows)} | "
        f"variant_hits={variant_hits} | original_tokens={original_tokens} | "
        f"tokens_used={tokens_used} | compression_applied={compression_applied} | "
        f"compression_ratio={compression_ratio:.3f}"
    )
    return RehydrationResponse(
        context=combined_context[: request.budget_tokens * 4] if request.budget_tokens else combined_context,
        tokens_used=tokens_used,
        original_tokens=original_tokens,
        compression_ratio=compression_ratio,
        quality_score=100,
        memories_included=len(rows),
        compression_applied=compression_applied,
    )
