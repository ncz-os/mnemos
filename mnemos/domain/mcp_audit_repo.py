"""Dispatch redacted MCP tool-call records to the store or the audit endpoint."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


async def persist_audit_record_via_http(
    *,
    tool: str,
    parameter_shape: dict[str, Any],
    outcome: str,
    error_class: str | None = None,
) -> bool:
    """POST one audit record to the API's `/v1/internal/mcp_audit`.

    Used by standalone MCP bridges (mcp-stdio, mcp-http) that don't
    own the lifecycle pool. The API endpoint derives caller_user_id
    + role from the auth context, so this body only carries the
    MCP-specific fields. The bridge's own bearer token authenticates
    the request — same token used for the underlying tool's REST
    calls.

    Round-2 of #146: prefer the active MCP backend context's api_key
    over settings.server.api_key. In per-user MCP mode
    (MNEMOS_MCP_TOKENS=user:mcp_token:api_key), each call carries
    its own backend api_key via context. Without this preference,
    the audit row would either fail (no global key) or be
    misattributed to the global-key user.

    Fire-and-forget: failures are swallowed at debug level. Returns
    True on HTTP 204, False otherwise.
    """
    try:
        from mnemos.core.config import get_settings
    except Exception as exc:
        logger.debug("mcp_audit_log http skipped (no settings): %s", exc)
        return False

    # Prefer the per-call MCP backend context api_key (per-user mode)
    # over the global settings.server.api_key.
    api_key: str = ""
    try:
        from mnemos.mcp.tools._runtime import current_mcp_backend_api_key

        ctx_key = current_mcp_backend_api_key()
        if ctx_key:
            api_key = ctx_key
    except Exception:
        # Defensive: if the runtime helper isn't importable, fall
        # back to settings (single-user / API-process case).
        pass

    try:
        settings = get_settings()
        base = (settings.server.base or "").rstrip("/")
        if not api_key:
            api_key = settings.server.api_key or ""
    except Exception as exc:
        logger.debug("mcp_audit_log http skipped (settings error): %s", exc)
        return False

    if not base or not api_key:
        logger.debug(
            "mcp_audit_log http skipped (base=%r api_key_set=%s)",
            base,
            bool(api_key),
        )
        return False

    try:
        import httpx
    except ImportError:
        logger.debug("mcp_audit_log http skipped (httpx unavailable)")
        return False

    url = f"{base}/v1/internal/mcp_audit"
    payload: dict[str, Any] = {
        "tool": tool,
        "parameter_shape": parameter_shape,
        "outcome": outcome,
    }
    if error_class is not None:
        payload["error_class"] = error_class

    # Round-3 residual #1 of #146: include
    # `X-Mnemos-Audit-Token` when the service-only credential is
    # configured. Bridges must be in the same trust zone as the API
    # process to know this token (typically: identical
    # MNEMOS_INTERNAL_AUDIT_TOKEN env across both processes via the
    # same systemd EnvironmentFile / docker-compose env). When
    # unset, the endpoint operates in legacy bearer-token mode.
    headers: dict[str, str] = {"Authorization": f"Bearer {api_key}"}
    audit_token = (settings.server.internal_audit_token or "").strip()
    if audit_token:
        headers["X-Mnemos-Audit-Token"] = audit_token

    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            r = await client.post(
                url,
                json=payload,
                headers=headers,
            )
        if r.status_code in (200, 204):
            return True
        logger.debug(
            "mcp_audit_log http write returned %s for tool=%s",
            r.status_code,
            tool,
        )
        return False
    except Exception as exc:
        logger.debug(
            "mcp_audit_log http write failed (tool=%s): %s",
            tool,
            exc,
        )
        return False


async def persist_audit_record(
    *,
    caller_user_id: str,
    role: str,
    tool: str,
    parameter_shape: dict[str, Any],
    outcome: str,
    error_class: str | None = None,
) -> bool:
    """Write through the in-process repository or the standalone bridge endpoint."""
    from mnemos.core import lifecycle

    try:
        backend = lifecycle.get_persistence_backend()
    except Exception:
        return await persist_audit_record_via_http(
            tool=tool,
            parameter_shape=parameter_shape,
            outcome=outcome,
            error_class=error_class,
        )

    try:
        await backend.mcp_audit.write(
            caller_user_id=caller_user_id,
            role=role,
            tool=tool,
            parameter_shape=parameter_shape,
            outcome=outcome,
            error_class=error_class,
        )
    except Exception as exc:
        logger.debug("mcp_audit_log persist failed (tool=%s): %s", tool, type(exc).__name__)
        return False
    return True
