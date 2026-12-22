#!/usr/bin/env python3
"""
MNEMOS MCP Server — Model Context Protocol interface to MNEMOS memory system.

Transport: stdio (Claude Code spawns this process directly)
Backend:   MNEMOS REST API (default http://localhost:5002, override via MNEMOS_BASE env var)

For remote MNEMOS (e.g. from macOS connecting to api-host):
  Set MNEMOS_BASE=http://<host>:5002 in the MCP server config,
  or use SSH transport: command=ssh, args=[user@host,
  /path/to/mnemos/venv/bin/python, /path/to/mnemos/mcp_server.py]

IMPORTANT: All logging must go to stderr. Any stdout output corrupts MCP JSON-RPC framing.
"""

import asyncio
import json
import logging
import sys
from typing import Any

import httpx
import mcp.types as types
from mcp.server.stdio import stdio_server

from mnemos.mcp._sdk_compat import build_tool_server
from mnemos.mcp.tools import TOOL_REGISTRY, execute_tool, tool_input_schema, user_from_context

# Stderr-only logging — stdout is reserved for JSON-RPC frames
logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
logger = logging.getLogger("mnemos-mcp")


# ── Tool registry ─────────────────────────────────────────────────────────────
#
# The `mcp` SDK changed its low-level `Server` registration API between
# 1.x (decorator-based: `@app.list_tools()` / `@app.call_tool()`, handlers
# take no arguments and return bare lists) and 2.x (constructor callbacks
# `on_list_tools` / `on_call_tool`, handlers take `(ctx, params)` and must
# return fully-shaped result models — `ListToolsResult` / `CallToolResult` —
# which the runner serializes directly onto the wire).
#
# MNEMOS pins `mcp>=1.30.0,<2`, but fleet/CI hosts carry both. This module
# registers the SAME two behaviors on either API without changing dispatch
# semantics: `execute_tool(name, arguments, user=user_from_context())` runs
# exactly as before, and the returned text is the same JSON payload.
# The SDK-specific binding lives in `mnemos.mcp._sdk_compat.build_tool_server`.


async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(name=name, description=tool["description"], inputSchema=tool_input_schema(tool))
        for name, tool in TOOL_REGISTRY.items()
    ]


# ── Tool dispatch ─────────────────────────────────────────────────────────────


def _memory_text(name: str, result: dict[str, Any]) -> str:
    from mnemos.domain.models import supersession_banner

    if name == "get_memory":
        banners = [result.get("supersession_banner") or supersession_banner(result)]
    elif name in {"search_memories", "list_memories"}:
        banners = [supersession_banner(row) for row in result.get("memories", [])]
    else:
        banners = []
    return "\n".join([*(banner for banner in banners if banner), json.dumps(result, indent=2)])


async def call_tool(name: str, arguments: dict[str, Any]) -> list[types.TextContent]:
    try:
        result = await execute_tool(name, arguments or {}, user=user_from_context())
        return [types.TextContent(type="text", text=_memory_text(name, result))]
    except httpx.HTTPStatusError as e:
        detail = {}
        try:
            detail = e.response.json()
        except Exception:
            detail = {"raw": e.response.text[:500]}
        return [
            types.TextContent(
                type="text",
                text=json.dumps({"error": str(e), "detail": detail}, indent=2),
            )
        ]
    except Exception as e:
        logger.error(f"Tool {name} failed: {e}", exc_info=True)
        return [
            types.TextContent(
                type="text",
                text=json.dumps({"error": str(e)}, indent=2),
            )
        ]


# The one shared server instance: the stdio bridge runs it, and the HTTP/SSE
# bridge imports it (mnemos/mcp/http.py) so both transports expose the same
# tool surface. Wiring goes through build_tool_server so the module imports
# cleanly on both mcp 1.x and mcp 2.x.
app = build_tool_server(
    "mnemos",
    list_tools=list_tools,
    call_tool=call_tool,
)


# ── Entry point ───────────────────────────────────────────────────────────────


async def main():
    try:
        async with stdio_server() as (read_stream, write_stream):
            init_options = app.create_initialization_options()
            if hasattr(app, "list_tools"):
                # mcp 1.x — Server.run drives the handshake session.
                await app.run(
                    read_stream,
                    write_stream,
                    init_options,
                )
            else:
                # mcp 2.x — Server.run drives a dual-era loop whose init gate
                # rejects legacy handshake clients; serve_loop drives the
                # classic initialize-once/session flow stdio clients expect.
                # serve_loop requires an entered lifespan state, so enter the
                # server's lifespan context manager for the duration of the
                # connection (the streamable-HTTP manager does the same).
                from mcp.server.runner import serve_loop

                async with app.lifespan(app) as lifespan_state:
                    await serve_loop(
                        app,
                        read_stream,
                        write_stream,
                        lifespan_state=lifespan_state,
                        init_options=init_options,
                    )
    finally:
        # Round-3 residual #2 of #146 (#149): drain in-flight MCP
        # audit persist tasks before the loop closes. Without this,
        # stdio bridges can deliver the tool result and exit while
        # the audit HTTP POST is still in-flight — asyncio.run would
        # cancel the task and silently lose the row.
        from mnemos.mcp.tools._security import drain_pending_audit_tasks

        try:
            # #163: log the drain count for parity with the http bridge —
            # stdio operators get the same shutdown observability
            # ("drained N pending mcp_audit_log persist tasks").
            #
            # round-2: stdio's basicConfig sets level=WARNING (line 29),
            # so logger.info would be suppressed. Use logger.warning
            # because a non-zero drain count IS noteworthy: it means
            # audit writes were still lagging when the process exited.
            # The http bridge runs under uvicorn (INFO by default) so
            # logger.info works there; here, warning is the right
            # level to surface under stdio's tighter WARNING floor.
            drained = await drain_pending_audit_tasks(timeout=5.0)
            if drained:
                logger.warning(
                    "drained %d pending mcp_audit_log persist task(s) on shutdown",
                    drained,
                )
        except Exception:
            # Drain failures must NOT propagate; the underlying
            # logger entry is the always-on surface.
            logger.exception("mcp_audit drain on stdio shutdown failed")


if __name__ == "__main__":
    asyncio.run(main())
