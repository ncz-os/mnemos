"""Session ingestion endpoint."""

import logging

from fastapi import APIRouter, Depends, HTTPException

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.memory_mutations import (
    _assert_no_active_deletion,
    _insert_memory_with_created_webhook,
    _schedule_outbox_deliveries,
)
from mnemos.api.persistence_helpers import backend_or_503, maybe_set_pg_rls, require_write_allowed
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
    permission_mode = _validate_permission_mode(request.permission_mode, default=600)
    # Check the caller scope before processing the session. Root may write
    # during a pending deletion.
    backend = backend_or_503()
    if user.role != "root":
        await _assert_no_active_deletion(
            backend,
            owner_id=user.user_id,
            namespace=user.namespace,
        )
    stored_ids = []
    try:
        data = request.raw_data
        nats_intents = []
        delivery_ids: list[str] = []
        async with backend.transactional() as tx:
            await maybe_set_pg_rls(tx, user)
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
                # The scope the row is stored under (the vault when it
                # holds a credential record), checked with the write.
                if user.role != "root":
                    await _assert_no_active_deletion(
                        backend,
                        owner_id=user.user_id,
                        namespace=classified.namespace,
                        tx=tx,
                    )
                nats_intents.extend(
                    await _insert_memory_with_created_webhook(
                        backend=backend,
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
                        delivery_ids=delivery_ids,
                    )
                )
                stored_ids.append(mem_id)

        from mnemos.nats import publish_event as _nats_publish_event

        for subject, payload, msg_id in nats_intents:
            await _nats_publish_event(subject, payload, msg_id=msg_id)
        _schedule_outbox_deliveries(delivery_ids)

        # Post-mutation cache invalidation: bump the visibility epoch
        # so any in-flight search cache reads at the old epoch are
        # orphaned, and drop the legacy stats:global key. The epoch bump
        # also invalidates the MCP principal cache.
        await _lc.bump_visibility_epoch(
            "session_ingest",
            drop_stats_keys=("stats:global",),
        )

        logger.info(f"Session {request.session_id} ingested: {len(stored_ids)} records")
        return SessionIngestResponse(
            success=True,
            session_id=request.session_id,
            stored_count=len(stored_ids),
            memory_ids=stored_ids,
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Session ingestion failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Internal server error")
