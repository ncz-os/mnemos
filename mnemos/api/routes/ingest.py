"""Session ingestion endpoint."""

import logging

import asyncpg
from fastapi import APIRouter, Depends, HTTPException

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.memory_mutations import (
    _assert_no_active_deletion,
    _insert_memory_with_created_webhook,
    _rls_context,
)
from mnemos.api.persistence_helpers import backend_or_503, require_postgres_pool_or_503, require_write_allowed
from mnemos.api.read_policy import _validate_permission_mode
from mnemos.core.ids import new_memory_id
from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.domain.models import SessionIngestRequest, SessionIngestResponse

logger = logging.getLogger(__name__)
router = APIRouter()


def _extract_readable(items: list, max_items: int = 20) -> str:
    """Extract human-readable text from session items.

    Handles common message formats ({role, content}, {type, text}, plain strings).
    Caps at max_items to prevent unbounded memory growth.
    Never calls str() on arbitrary objects — only extracts validated string fields.
    """
    parts = []
    for item in items[:max_items]:
        if isinstance(item, dict):
            content = item.get("content") or item.get("text") or item.get("body") or ""
            if not isinstance(content, str):
                continue
            role = item.get("role") or item.get("type") or ""
            parts.append(f"[{role}] {content[:500]}" if role else content[:500])
        elif isinstance(item, str):
            parts.append(item[:500])
    return "\n".join(parts) if parts else "(no readable content)"


@router.post("/ingest/session", response_model=SessionIngestResponse)
async def ingest_session(request: SessionIngestRequest, user: UserContext = Depends(get_current_user)):
    """Ingest Claude Code session data into MNEMOS."""
    require_write_allowed()
    require_postgres_pool_or_503(route_label="POST /v1/ingest/session")
    permission_mode = _validate_permission_mode(request.permission_mode, default=600)
    # CF-09 GDPR fence (MN-05): this route writes memory rows under the
    # caller's own (user_id, namespace) scope, exactly like the single create
    # that answers 409 while a deletion request is inside its grace window.
    # Without the probe a session ingested mid-deletion lands rows the sweep
    # cannot see (``deleted_at IS NULL``) that the hard delete then skips --
    # ghost memories surviving a request recorded as ``hard_deleted``. Refuse
    # before the first row, and OUTSIDE the try below: that block folds every
    # exception into a 500, which would report a deletion refusal as a server
    # error. Root keeps the documented tombstone-injection bypass. The probe
    # takes the persistence BACKEND (the fence is backend-neutral), not the
    # raw pool this route uses for the insert.
    if user.role != "root":
        await _assert_no_active_deletion(
            backend_or_503(),
            owner_id=user.user_id,
            namespace=user.namespace,
        )
    stored_ids = []
    try:
        data = request.raw_data
        async with _lc.get_pool_manager().acquire() as conn:
            nats_intents = []
            async with _rls_context(conn, user):
                async with conn.transaction() as raw_tx:
                    from mnemos.persistence.postgres import PostgresTransaction

                    # Wrap the open raw transaction in its backend shape so
                    # the audit-chain write and webhook dispatch join it
                    # through the repositories.
                    tx = PostgresTransaction(conn, raw_tx)
                    for key, fallback_key, item_type, label, category in (
                        ("messages", "prompts", "messages", "messages", "session_activity"),
                        ("code_blocks", None, "code", "code blocks", "session_code"),
                        ("tool_operations", "tools", "tools", "tool operations", "session_tools"),
                    ):
                        items = data.get(key, [])
                        if not items and fallback_key:
                            items = data.get(fallback_key, [])
                        if not items:
                            continue

                        content = f"Session {request.session_id} — {len(items)} {label}\n{_extract_readable(items)}"
                        mem_id = new_memory_id()
                        metadata = {
                            "source": request.source,
                            "session_id": request.session_id,
                            "machine_id": request.machine_id,
                            "agent_id": request.agent_id,
                            "git_commit": request.git_commit,
                            "item_count": len(items),
                            "item_type": item_type,
                        }
                        classified = classify_persisted_text_fields(
                            content=content,
                            verbatim_content=content,
                            metadata=metadata,
                            namespace=user.namespace,
                            classified_at="session_ingest",
                            memory_id=mem_id,
                            principal=user.user_id,
                            api_key_id=user.api_key_id,
                        )
                        nats_intents.extend(
                            await _insert_memory_with_created_webhook(
                                conn=conn,
                                tx=tx,
                                mem_id=mem_id,
                                content=content,
                                category=category,
                                subcategory=None,
                                metadata=classified.metadata,
                                owner_id=user.user_id,
                                namespace=classified.namespace,
                                permission_mode=permission_mode,
                                verbatim_content=content,
                                source_model=None,
                                source_provider=request.source,
                                source_session=request.session_id,
                                source_agent=request.agent_id,
                                audit_writer_id=user.user_id,
                                audit_actor=getattr(user, "agent_id", None),
                            )
                        )
                        stored_ids.append(mem_id)

        from mnemos.nats import publish_event as _nats_publish_event

        for subject, payload, msg_id in nats_intents:
            await _nats_publish_event(subject, payload, msg_id=msg_id)

        # Post-mutation cache invalidation: bump the visibility epoch
        # so any in-flight search cache reads at the old epoch are
        # orphaned, and drop the legacy stats:global key. The legacy
        # delete-only path missed the search caches (up to five minutes
        # of stale hits) and the MCP principal cache; the canonical
        # epoch helper closes both windows.
        try:
            await _lc._vis_epoch_get_incr()
        except Exception:
            logger.debug("visibility epoch bump failed", exc_info=True)

        if _lc._cache:
            try:
                await _lc._cache.delete("stats:global")
            except Exception:
                pass

        logger.info(f"Session {request.session_id} ingested: {len(stored_ids)} records")
        return SessionIngestResponse(
            success=True,
            session_id=request.session_id,
            stored_count=len(stored_ids),
            memory_ids=stored_ids,
        )
    except asyncpg.PostgresError as e:
        logger.error(f"Session ingestion DB error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")
    except Exception as e:
        logger.error(f"Session ingestion failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")
