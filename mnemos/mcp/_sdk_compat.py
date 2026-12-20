"""Version-tolerant construction of the low-level MCP ``Server``.

The MCP SDK changed how a low-level server registers its tool handlers:

* **mcp 1.x** exposes the convenience decorators
  ``Server.list_tools()`` / ``Server.call_tool()``. The decorated
  coroutine returns a bare ``list[types.Tool]`` (or ``list[ContentBlock]``).
* **mcp 2.x** removed those decorators. Handlers are supplied to the
  constructor as ``on_list_tools=`` / ``on_call_tool=`` callbacks whose
  signature is ``(ctx, params)`` and whose return value is the wrapped
  ``types.ListToolsResult`` / ``types.CallToolResult``.

MNEMOS supports both generations, so the tool surface is wired through
:func:`build_tool_server` instead of binding the decorators directly. A
module that imported the 1.x decorators under mcp 2.x raised
``AttributeError: 'Server' object has no attribute 'list_tools'`` at
IMPORT time, which took down every module that imported it (the HTTP/SSE
bridge among them) rather than failing one call.

The detection is by capability, not by version string: the 1.x path is
taken when the installed ``Server`` still carries the decorators. An
unrecognised SDK therefore falls through to the 2.x constructor form and
fails loudly at wiring time (a ``TypeError`` naming the unexpected
keyword) instead of at import time in a caller's module.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Awaitable, Callable, Sequence

import mcp.types as types

if TYPE_CHECKING:  # pragma: no cover - typing only
    from mcp.server import Server

__all__ = ["build_tool_server"]

#: Signature of the caller's ``list_tools`` coroutine.
ListToolsFn = Callable[[], Awaitable[Sequence[types.Tool]]]
#: Signature of the caller's ``call_tool`` coroutine.
CallToolFn = Callable[[str, dict[str, Any]], Awaitable[Sequence[Any]]]


def build_tool_server(
    name: str,
    *,
    list_tools: ListToolsFn,
    call_tool: CallToolFn,
) -> "Server":
    """Return a low-level MCP ``Server`` wired to the given tool handlers.

    ``list_tools`` and ``call_tool`` are the caller's own coroutines and
    keep their meaning across both SDK generations: the first yields the
    tool definitions, the second dispatches one call and yields its
    content blocks. The SDK-specific wiring (1.x decorators vs 2.x
    constructor callbacks, and the wrapped result types the 2.x
    callbacks must return) is handled here.

    The returned server exposes the same ``run()`` /
    ``create_initialization_options()`` surface on both generations, so
    callers do not branch on the SDK version themselves.
    """
    # Resolve the Server class at CALL time, not at module import time.
    # Tests that exercise the wiring replace the whole ``mcp`` package in
    # sys.modules with a stub before importing the module under test; a
    # module-level ``from mcp.server import Server`` would have captured
    # the real class before the stub was installed, and the stub's
    # decorators would then never be used.
    from mcp.server import Server

    if hasattr(Server, "list_tools"):
        # mcp 1.x: register through the convenience decorators.
        server = Server(name)
        server.list_tools()(list_tools)
        server.call_tool()(call_tool)
        return server

    # mcp 2.x: the constructor takes the handlers directly. Both callbacks
    # receive ``(ctx, params)`` and must return the WRAPPED result type.
    async def on_list_tools(ctx: Any, params: Any = None) -> types.ListToolsResult:
        return types.ListToolsResult(tools=list(await list_tools()))

    async def on_call_tool(ctx: Any, params: Any) -> types.CallToolResult:
        content = await call_tool(params.name, params.arguments or {})
        return types.CallToolResult(content=list(content))

    return Server(
        name,
        on_list_tools=on_list_tools,
        on_call_tool=on_call_tool,
    )
