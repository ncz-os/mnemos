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
from mnemos.core.ids import new_memory_id  # noqa: F401  (re-exported: routes patch it here)
from mnemos.domain.deletion_fence import (
    assert_no_active_deletion,
    assert_no_active_deletion_for_scopes,
)
from mnemos.domain.memory_origin import (
    OriginValidationError,
    origin_metadata_update,
    validate_origin,
)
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


async def _reembed_memory_after_patch(
    backend,
    memory_id: str,
    *,
    embed_text: str,
    expected_revision: str,
) -> None:
    """Refresh the stored vector for a just-PATCHed memory (NG-MN-13, CROSS-T02).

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
        async with backend.transactional() as tx:
            cleared = await backend.memories.clear_memory_embedding_if_revision(
                tx, memory_id, expected_revision=expected_revision
            )
        if not cleared:
            logger.debug(
                "[update_memory] post-PATCH stale-vector clear fenced out "
                "for %s: revision %s no longer matches, a newer revision "
                "owns the row's vector",
                memory_id,
                expected_revision,
            )
        return
    async with backend.transactional() as tx:
        applied = await backend.memories.set_memory_embedding_if_revision(
            tx, memory_id, vec, expected_revision=expected_revision
        )
    if not applied:
        logger.debug(
            "[update_memory] post-PATCH re-embed fenced out for %s: "
            "revision %s no longer matches, the newer revision's vector "
            "stands",
            memory_id,
            expected_revision,
        )


async def _invalidate_caches_after_mutation() -> None:
    """Invalidate read-side caches after any memory write.

    The ``/stats`` cache entry (``stats:global:v2``) is still dropped:
    it belongs to the stats surface, not the search surface. There is no
    cached search response to evict — ``_lc._cache`` is hard-wired to
    ``None`` (no Redis in the runtime) and the search handler reads no
    cache.

    The visibility epoch is STILL bumped here: the MCP
    principal-context cache (role / namespace — authorization inputs)
    subscribes to it, so a revoke must advance the epoch.
    """
    if _lc._cache:
        try:
            await _lc._cache.delete("stats:global:v2")
        except Exception:
            pass
    try:
        await _lc._vis_epoch_get_incr()  # bump; errors silently
    except Exception:
        pass


# #183: removed `_read_visibility_predicate` adapter — defined but
# never called. Callers either pull `read_visibility_predicate`
# directly from mnemos.core.visibility or use one of the
# `_listing_visibility_for` / `_mutation_visibility_for` helpers.


async def _insert_memory_with_created_webhook(
    *,
    conn,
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
    tx: Optional[object] = None,
):
    """Insert a canonical memory row and enqueue memory.created in the same txn.

    ``tx`` is the caller's backend transaction wrapper when one exists; it
    joins the audit-chain write and the webhook fan-out so both run inside
    the caller's open transaction. Raw connections without it fall back to
    the ``_mnemos_transaction`` marker or a bare wrapper for the audit chain
    only — the webhook dispatch below keys off ``tx``, never the fallback.
    """
    verbatim = verbatim_content if verbatim_content is not None else content
    await conn.execute(
        "INSERT INTO memories "
        "(id, content, category, subcategory, metadata, quality_rating, verbatim_content, "
        "owner_id, namespace, permission_mode, "
        "source_model, source_provider, source_session, source_agent) "
        "VALUES ($1, $2, $3, $4, $5::jsonb, 75, $6, $7, $8, $9, $10, $11, $12, $13)",
        mem_id,
        content,
        category,
        subcategory,
        json.dumps(metadata or {}),
        verbatim,
        owner_id,
        namespace,
        permission_mode,
        source_model,
        source_provider,
        source_session,
        source_agent,
    )
    if audit_writer_id:
        from mnemos.audit.route_helper import AuditActorUnattestableError

        # ``audit_tx`` is local to the audit chain: when the caller holds no
        # transaction of its own, the audit helper still needs a
        # transaction-like handle, so fall back to the connection's
        # ``_mnemos_transaction`` marker or a bare wrapper. Never assign it
        # back to ``tx`` — that leaks the fallback wrapper into the webhook
        # dispatch below, which must see whether the CALLER had an open
        # transaction and answer with ``tx=`` or ``conn=`` accordingly.
        audit_tx = tx if tx is not None else getattr(conn, "_mnemos_transaction", None)
        if audit_tx is None:
            from mnemos.persistence.postgres import PostgresTransaction

            # PostgresTransaction takes (conn, tx): tx is the driver
            # transaction handle used by commit()/rollback(). Raw pool
            # connections have no open driver transaction (each statement
            # autocommits), so the wrapper carries None and its
            # commit/rollback short-circuit.
            audit_tx = PostgresTransaction(conn, None)
        try:
            backend = _lc.get_persistence_backend()
            await _write_memory_mutation_audit_entry(
                backend,
                audit_tx,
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
        except Exception:
            from mnemos.core.config import audit_chain_required_flag

            if audit_chain_required_flag():
                raise
            logger.exception("[ingest/create] audit-chain write failed for memory %s", mem_id)

    event_payload = {
        "memory_id": mem_id,
        "category": category,
        "subcategory": subcategory,
        "content": _redacted_for_webhook(content, metadata),
        "owner_id": owner_id,
        "namespace": namespace,
    }

    from mnemos.webhooks.dispatcher import dispatch as _dispatch_webhook

    # Webhook dispatch joins the caller's open transaction when one exists
    # (``tx=``); otherwise the dispatcher opens its own (``conn=``).
    if tx is None:
        await _dispatch_webhook(
            "memory.created",
            event_payload,
            conn=conn,
            owner_id=owner_id,
            namespace=namespace,
        )
    else:
        await _dispatch_webhook(
            "memory.created",
            event_payload,
            tx=tx,
            owner_id=owner_id,
            namespace=namespace,
        )

    from mnemos.nats.client import get_node_name as _nats_get_node_name

    safe_ns = safe_subject_segment(namespace)
    nats_intents: list[NatsPublishIntent] = [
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

    return nats_intents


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
