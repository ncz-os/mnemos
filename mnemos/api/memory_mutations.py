"""Write-path side effects: audit, outbox, NATS and the deletion fence.

The write half of the memory API has a handful of side effects that are not
part of the row itself — the per-memory audit-chain entry, the transactional
webhook outbox, the NATS ``memory.created`` intents, the read-side cache and
visibility-epoch invalidation, and the fence that refuses to write onto a
scope whose deletion grace window is running. They lived in
``mnemos/api/routes/memories.py`` and were imported from there by ``dag.py``,
the CLI and the MCP tools, which made one route module the shared library for
the others. They live here instead: routes import from this module, and
routes do not import each other's private names (enforced by the
import-linter contract in ``pyproject.toml``).

Nothing here has been changed in behaviour; the functions moved verbatim.
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import HTTPException

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext
from mnemos.api.read_policy import _redacted_for_webhook
from mnemos.core.embedding_identity import admit_vector, record_vector_model
from mnemos.core.ids import new_memory_id  # noqa: F401  (re-exported: routes patch it here)
from mnemos.domain.deletion_fence import (
    assert_no_active_deletion,
    assert_no_active_deletion_for_scopes,
)
from mnemos.domain.memory_citations import (
    CitationValidationError,
    citations_metadata_update,
)
from mnemos.domain.memory_origin import (
    OriginValidationError,
    origin_metadata_update,
    validate_origin,
)
from mnemos.persistence.base import DuplicateMemoryError, memory_insert_succeeded
from mnemos.persistence.nats_events import safe_subject_segment

logger = logging.getLogger(__name__)

NatsPublishIntent = tuple[str, dict, str]


def _origin_http_error(exc: OriginValidationError) -> HTTPException:
    """Map a malformed ``origin`` to a clear 422 naming the offending field.

    Shared by every write surface that accepts an ``origin`` (REST create,
    bulk create, PATCH, and the write-side helpers below) so a malformed
    block is rejected at the edge with an actionable message — never
    silently dropped, and never a generic 500.
    """
    return HTTPException(status_code=422, detail=f"origin.{exc.field}: {exc}")


def _merge_validated_origin(metadata: dict | None, origin: dict | None) -> dict | None:
    """Validate ``origin`` through the shared helper and merge it into metadata.

    Returns the merged metadata mapping (the reserved ``origin`` key set to
    the validated block), or ``metadata`` unchanged when no origin was
    supplied. Raises :class:`OriginValidationError` for a malformed block.
    """
    block = validate_origin(origin)
    if block is None:
        return metadata
    return origin_metadata_update(metadata, block)


def _citations_http_error(exc: CitationValidationError) -> HTTPException:
    """Map a malformed ``citations`` value to a 422 naming the offending part."""
    return HTTPException(status_code=422, detail=f"citations{exc.field}: {exc}")


def _merge_validated_citations(metadata: dict | None, citations: list | None) -> dict | None:
    """Validate ``citations`` through the shared helper and merge it into metadata.

    ``None`` returns ``metadata`` unchanged. A list replaces the reserved
    ``citations`` key (an empty list removes it). Raises
    :class:`CitationValidationError` for a malformed value.
    """
    if citations is None:
        return metadata
    return citations_metadata_update(metadata, citations)


async def _write_memory_mutation_audit_entry(
    backend,
    tx,
    *,
    op: str,
    memory_id: str,
    content: str,
    category: str,
    subcategory: str | None,
    metadata: dict | None,
    writer_id: str,
    embedding=None,
    access: dict | None = None,
    actor: str | None = None,
) -> None:
    """Append a route-side audit-chain entry for one memory mutation.

    ``access`` carries the owner, namespace and permission mode to sign
    when the caller already holds them (a delete passes the locked
    pre-image, since the row may be gone by the time the entry is
    written). Anything it omits is read from the row inside the same
    transaction by the audit helper. ``actor`` names the acting agent;
    ``None`` means no signed agent acted.

    This keeps the single create/update/delete and bulk-create paths on the
    same helper so new write paths do not accidentally bypass the Ed25519
    per-memory chain. The helper intentionally preserves the legacy API
    behavior: when audit is disabled, unsupported by the backend, or missing
    a session secret, the data write still commits.
    """
    from mnemos.audit.route_helper import write_configured_audit_entry

    await write_configured_audit_entry(
        backend,
        tx,
        op=op,
        memory_id_str=memory_id,
        snapshot={
            "content": content,
            "category": category,
            "subcategory": subcategory,
            "metadata": metadata,
            "embedding": embedding,
            **_access_for_audit(access),
        },
        writer_id=writer_id,
        actor=actor,
    )


def _access_for_audit(row) -> dict:
    """The access columns present on ``row``, for the signed audit payload."""
    if not row:
        return {}
    from mnemos.audit.route_helper import ACCESS_FIELDS

    return {name: row[name] for name in ACCESS_FIELDS if name in row}


def _metadata_for_audit(value) -> dict | None:
    if value is None:
        return None
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        if not value:
            return None
        try:
            parsed = json.loads(value)
        except Exception:
            return {"_raw": value}
        return parsed if isinstance(parsed, dict) else {"_value": parsed}
    try:
        return dict(value)
    except Exception:
        return None


# The fence is domain logic, not route policy: the MPF/CHARON importers write
# memories from below the API layer and must run the same probe, and
# ``mnemos.domain`` may not import ``mnemos.api`` under the layered
# import-linter contract. Re-exported under the historical private name as the
# SAME object -- not a wrapper -- because route modules and the tests that
# patch ``memory_mutations._assert_no_active_deletion`` resolve this name.
_assert_no_active_deletion = assert_no_active_deletion
_assert_no_active_deletion_for_scopes = assert_no_active_deletion_for_scopes


def _schedule_outbox_deliveries(delivery_ids: list[str]) -> None:
    """Schedule HTTP send attempts for newly-enqueued outbox rows.

    Called AFTER the writing transaction commits so the delivery
    worker sees a committed row when it runs. ``_attempt_delivery``
    is imported lazily to avoid pulling the webhook subsystem into
    edge-profile cold paths.
    """
    if not delivery_ids:
        return
    from mnemos.webhooks.sender import _attempt_delivery

    for did in delivery_ids:
        _lc._schedule_delivery_attempt(_attempt_delivery(str(did)))


async def _publish_nats_with_timeout(
    subject: str,
    payload: dict,
    *,
    msg_id: str,
) -> None:
    from mnemos.core.config import get_settings
    from mnemos.nats import publish_event as _nats_publish_event

    timeout = float(get_settings().nats.publish_timeout_seconds)
    try:
        await asyncio.wait_for(
            _nats_publish_event(subject, payload, msg_id=msg_id),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        logger.warning(
            "NATS publish timed out after %.3fs for %s; scheduling retry",
            timeout,
            subject,
        )
        try:
            _lc._schedule_background(_nats_publish_event(subject, payload, msg_id=msg_id))
        except RuntimeError as exc:
            logger.warning("NATS publish retry scheduling failed for %s: %s", subject, exc)


async def _publish_bulk_created_events(events: list[dict], source_node: str) -> None:
    """Publish bulk-create events concurrently without flooding NATS."""
    if not events:
        return
    from mnemos.core.config import get_settings

    semaphore = asyncio.Semaphore(get_settings().nats.bulk_publish_concurrency)

    async def _publish_one(event: dict) -> None:
        safe_ns = safe_subject_segment(event["namespace"])
        async with semaphore:
            try:
                await _publish_nats_with_timeout(
                    f"mnemos.memory.created.{safe_ns}",
                    {**event, "source_node": source_node},
                    msg_id=f"{event['memory_id']}.created",
                )
            except Exception as exc:
                logger.warning(
                    "NATS bulk-create publish failed for %s: %s",
                    event["memory_id"],
                    exc,
                )

    await asyncio.gather(*(_publish_one(event) for event in events))


async def _clear_memory_embedding(backend, tx, memory_id: str, *, expected_revision: str) -> bool:
    """Remove a row's vector and its model record while the row is at ``expected_revision``."""
    cleared = await backend.memories.clear_memory_embedding_if_revision(
        tx, memory_id, expected_revision=expected_revision
    )
    forget = getattr(backend.memories, "record_embedding_model", None)
    if cleared and forget is not None:
        await forget(tx, memory_id, None)
    return bool(cleared)


async def _patch_embedding_status(backend, memory_id: str, expected_revision: str) -> bool | None:
    """Report the committed revision's current state, including a concurrent backfill."""
    try:
        async with backend.transactional() as tx:
            return await backend.memories.embedding_present_at_revision(
                tx, memory_id, expected_revision=expected_revision
            )
    except Exception:
        logger.warning("[update_memory] could not read embedding status for %s", memory_id, exc_info=True)
        return None


async def _reembed_memory_after_patch(
    backend,
    memory_id: str,
    *,
    embed_text: str,
    expected_revision: str,
    already_cleared: bool = False,
) -> Optional[bool]:
    """Refresh the stored vector for a just-PATCHed memory (NG-MN-13, CROSS-T02).

    Returns ``True`` when this revision has a vector, ``False`` when the row is
    left without one, and ``None`` when this revision cannot be confirmed. A caller
    that removed the old vector with the old text passes ``already_cleared``:
    a failure then changes nothing, so a vector stored for this revision in
    the meantime (by the backfill) is kept.

    Runs AFTER the update transaction commits (like the create path
    computes its embedding before opening the transaction): the model
    round trip must not hold a Postgres pool connection or the SQLite
    global lock, and the content write must already be durable when
    the vector lands. Whether the embedder RAISES or RETURNS NO VECTOR,
    the stale vector is cleared (embedding NULL) with a WARNING so the
    embedding backfill (``embedding IS NULL`` rows) picks the row up
    instead of semantic search silently matching the previous text.
    Both failure causes share ONE fenced-clear branch (CROSS-T02 r9
    review: the falsy-vector case is live code, handled separately
    from a successful embed, and the clear logic exists exactly once);
    a successful embed is the only path that writes. DB write errors on
    the upsert/clear propagate — the content is already committed, so a
    lost vector write must surface loudly rather than degrade to a
    half-state.

    Both the write and the failure-path clear are fenced by
    ``expected_revision`` (the committed content revision): a slower
    re-embed for an older PATCH cannot overwrite a newer committed
    vector, an older failure cannot clear it, and a row deleted and
    recreated during embedding cannot receive the old vector. The fence
    is applied by the backend's conditional ABC mutation inside the short
    write transaction — never by holding a lock across the embedder call.

    A fence miss (``False``) is the expected outcome when a newer
    revision has already claimed the row, but it is logged at DEBUG so a
    dropped vector write stays distinguishable in the logs from an
    applied one — otherwise a genuinely lost vector refresh is
    invisible.
    """
    # Control-flow contract (CROSS-T02 r9 review): the ``try:`` wraps ONLY
    # the embedder call. An exception is recorded in ``embed_error`` and
    # FALLS THROUGH — the except block never clears and returns, so there
    # is exactly one failure branch below and the falsy-vector case can
    # never be mistaken for dead code. A falsy vector (the embedder raised,
    # or it returned no vector) and a successful embed are handled
    # separately, as intended.
    vec: Optional[list] = None
    embed_error: Optional[Exception] = None
    try:
        # Layer-correct embedder call: the canonical implementation lives
        # in mnemos.core.lifecycle (below mnemos.api in the layered
        # import-linter contract). Do NOT import it back out of
        # mnemos.api.routes.memories here — that made every route importing
        # this module an indirect importer of a sibling route and broke
        # the "routes do not import each other's private names" contract
        # (NG-MN-13 regression, 2026-11). routes.memories itself binds the
        # same function, so patching either binding fakes the same model.
        vec = await _lc._get_embedding(embed_text)
    except Exception as exc:
        embed_error = exc

    if embed_error is not None or not vec:
        # Shared failure path: the embedder raised, or it produced no
        # vector. Either way the stored vector is stale (or absent) and
        # must be cleared so the backfill re-embeds the row.
        if embed_error is not None:
            logger.warning(
                "[update_memory] post-PATCH embed generation failed for %s (%s: %s); "
                "clearing stale vector so the backfill re-embeds the row",
                memory_id,
                type(embed_error).__name__,
                embed_error,
            )
        else:
            logger.warning(
                "[update_memory] post-PATCH embed generation returned empty for %s; "
                "clearing stale vector so the backfill re-embeds the row",
                memory_id,
            )
        if already_cleared:
            return await _patch_embedding_status(backend, memory_id, expected_revision)
        async with backend.transactional() as tx:
            cleared = await _clear_memory_embedding(backend, tx, memory_id, expected_revision=expected_revision)
        if not cleared:
            logger.debug(
                "[update_memory] post-PATCH stale-vector clear fenced out "
                "for %s: revision %s no longer matches, a newer revision "
                "owns the row's vector",
                memory_id,
                expected_revision,
            )
            return None
        return False
    applied = False
    async with backend.transactional() as tx:
        admitted = await admit_vector(backend.memories, tx, vec)
        if admitted:
            applied = await backend.memories.set_memory_embedding_if_revision(
                tx, memory_id, vec, expected_revision=expected_revision
            )
            if applied:
                await record_vector_model(backend.memories, tx, memory_id, vec)
        elif not already_cleared:
            cleared = await _clear_memory_embedding(backend, tx, memory_id, expected_revision=expected_revision)
            return False if cleared else None
    if not admitted:
        return await _patch_embedding_status(backend, memory_id, expected_revision)
    if not applied:
        logger.debug(
            "[update_memory] post-PATCH re-embed fenced out for %s: "
            "revision %s no longer matches, the newer revision's vector "
            "stands",
            memory_id,
            expected_revision,
        )
    return True if applied else None


async def _invalidate_caches_after_mutation() -> None:
    """Invalidate read-side caches after any memory write.

    The ``/stats`` cache entry (``stats:global:v2``) is still dropped:
    it belongs to the stats surface, not the search surface. There is no
    cached search response to evict — the runtime cache is hard-wired to
    ``None`` (no Redis in the runtime) and the search handler reads no
    cache.

    The visibility epoch is STILL bumped here (through
    ``_vis_epoch_get_incr`` inside the shared lifecycle helper): the MCP
    principal-context cache (role / namespace — authorization inputs)
    subscribes to it, so a revoke must advance the epoch.
    """
    await _lc.bump_visibility_epoch(
        "memory_mutation",
        drop_stats_keys=("stats:global:v2",),
    )


# #183: removed `_read_visibility_predicate` adapter — defined but
# never called. Callers either pull `read_visibility_predicate`
# directly from mnemos.core.visibility or use one of the
# `_listing_visibility_for` / `_mutation_visibility_for` helpers.


async def _insert_memory_with_created_webhook(
    *,
    backend,
    tx,
    mem_id: str,
    content: str,
    category: str,
    subcategory: Optional[str] = None,
    metadata: Optional[dict] = None,
    owner_id: str,
    namespace: str,
    permission_mode: int = 600,
    verbatim_content: Optional[str] = None,
    source_model: Optional[str] = None,
    source_provider: Optional[str] = None,
    source_session: Optional[str] = None,
    source_agent: Optional[str] = None,
    audit_writer_id: Optional[str] = None,
    audit_actor: Optional[str] = None,
    delivery_ids: Optional[list[str]] = None,
) -> list[NatsPublishIntent]:
    """Store a memory and enqueue its webhook in the caller's transaction.

    Outbox row ids are appended to ``delivery_ids`` for the caller to schedule
    after it commits.
    """
    inserted = await backend.memories.insert_memory(
        tx,
        memory_id=mem_id,
        content=content,
        category=category,
        subcategory=subcategory,
        metadata_json=json.dumps(metadata or {}),
        quality_rating=75,
        verbatim_content=verbatim_content if verbatim_content is not None else content,
        owner_id=owner_id,
        namespace=namespace,
        permission_mode=permission_mode,
        source_model=source_model,
        source_provider=source_provider,
        source_session=source_session,
        source_agent=source_agent,
        created=None,
        updated=None,
    )
    if not memory_insert_succeeded(inserted):
        raise DuplicateMemoryError(f"memory id {mem_id} already exists")
    if audit_writer_id:
        from mnemos.audit.route_helper import AuditActorUnattestableError

        try:
            await _write_memory_mutation_audit_entry(
                backend,
                tx,
                op="create",
                memory_id=mem_id,
                content=content,
                category=category,
                subcategory=subcategory,
                metadata=metadata,
                writer_id=audit_writer_id,
                actor=audit_actor,
            )
        except AuditActorUnattestableError:
            # An agent write is never recorded without its actor: refuse it in
            # every audit mode, not only when the chain is required.
            raise
        except Exception as exc:
            from mnemos.core.config import audit_chain_required_flag
            from mnemos.persistence.savepoint_state import is_transaction_fatal_error

            if is_transaction_fatal_error(exc) or audit_chain_required_flag():
                raise
            logger.exception("[ingest/create] audit-chain write failed for memory %s", mem_id)

    if backend.supports_webhooks:
        intents = await backend.webhooks.dispatch_event(
            tx,
            "memory.created",
            {
                "memory_id": mem_id,
                "category": category,
                "subcategory": subcategory,
                "content": _redacted_for_webhook(content, metadata),
                "owner_id": owner_id,
                "namespace": namespace,
            },
            owner_id=owner_id,
            namespace=namespace,
        )
        if delivery_ids is not None:
            delivery_ids.extend(intent.delivery_id for intent in intents)

    from mnemos.nats.client import get_node_name as _nats_get_node_name

    safe_ns = safe_subject_segment(namespace)
    return [
        (
            f"mnemos.memory.created.{safe_ns}",
            {
                "memory_id": mem_id,
                "namespace": namespace,
                "category": category,
                "source_node": _nats_get_node_name(),
            },
            f"{mem_id}.created",
        )
    ]


@asynccontextmanager
async def _rls_context(conn, user: UserContext):
    """Set PostgreSQL session variables for RLS when auth is active.

    Uses ``SELECT set_config(name, $1, true)`` rather than
    ``SET LOCAL <name> = $1`` because Postgres SET syntax does not
    accept bind parameters (the value position must be a literal —
    https://www.postgresql.org/docs/current/sql-set.html). The third
    argument ``true`` makes the binding transaction-local, equivalent
    to SET LOCAL. Same shape as ``maybe_set_pg_rls`` in
    ``mnemos.api.persistence_helpers`` so the two RLS context paths
    cannot drift.
    """
    if _lc._rls_enabled and user.authenticated:
        async with conn.transaction():
            await conn.execute(
                "SELECT set_config('mnemos.current_user_id', $1, true)",
                user.user_id,
            )
            await conn.execute(
                "SELECT set_config('mnemos.current_role', $1, true)",
                user.role,
            )
            yield conn
    else:
        yield conn
