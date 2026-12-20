"""SDK-version-agnostic helpers for driving an MCP client session.

The MCP SDK changed the type of ``ClientSession``'s ``read_timeout_seconds``
between its 1.x and 2.x generations:

* **1.x** takes a ``datetime.timedelta``.
* **2.x** takes a ``float`` (seconds) and adds it to a monotonic clock
  reading.

Passing the wrong one raises ``TypeError: unsupported operand type(s) for
+: 'float' and 'datetime.timedelta'`` from inside the SDK's request clock,
which surfaces as an opaque ``ExceptionGroup`` from the caller's
``async with`` block rather than as an argument error at the call site.

These helpers pass whichever form the INSTALLED SDK expects, so the same
test body drives both generations.
"""

from __future__ import annotations

import importlib
import inspect
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any


def read_timeout_seconds(seconds: float) -> Any:
    """Return the ``read_timeout_seconds`` value the installed SDK expects.

    ``seconds`` is the timeout in seconds; the returned value is a
    ``timedelta`` on mcp 1.x and a ``float`` on mcp 2.x.
    """
    from mcp.client.session import ClientSession

    annotation = inspect.signature(ClientSession.__init__).parameters["read_timeout_seconds"].annotation
    # The annotation is a string under `from __future__ import annotations`
    # in the SDK, so match on the text rather than the resolved object.
    if "timedelta" in str(annotation):
        return timedelta(seconds=seconds)
    return float(seconds)


def call_read_timeout_seconds(seconds: float) -> Any:
    """Return the per-call ``read_timeout_seconds`` the installed SDK expects.

    ``Session.call_tool`` takes the same option as the session
    constructor, but the SDK versions differ in the type just the same.
    """
    from mcp.client.session import ClientSession

    annotation = inspect.signature(ClientSession.call_tool).parameters["read_timeout_seconds"].annotation
    if "timedelta" in str(annotation):
        return timedelta(seconds=seconds)
    return float(seconds)


def tool_input_schema(tool: Any) -> dict[str, Any]:
    """Return a tool's JSON schema under either SDK generation.

    mcp 2.x renamed the ``Tool`` field from ``inputSchema`` to
    ``input_schema`` (keeping ``inputSchema`` as the validation alias), so
    reading the attribute by its old name raises ``AttributeError`` on 2.x.
    """
    schema = getattr(tool, "input_schema", None)
    if schema is None:
        schema = tool.inputSchema
    return schema


def call_result_is_error(call_result: Any) -> bool:
    """Return whether a call result is an error, under either SDK generation.

    mcp 2.x renamed ``CallToolResult.isError`` to ``is_error``.
    """
    value = getattr(call_result, "is_error", None)
    if value is None:
        value = call_result.isError
    return bool(value)


def _sdk_http_module() -> Any:
    """Return the HTTP client module the installed mcp SDK wants.

    mcp 1.x builds its transports on ``httpx``; mcp 2.x depends on and uses
    ``httpx2`` (a separate distribution, declared by the SDK itself), and the
    ``timeout`` it accepts is an ``httpx2.Timeout``. Resolve the module the SDK
    actually exports instead of hard-coding one name so the helper speaks
    whichever generation is installed.
    """
    from mcp.client import streamable_http as mod

    module = getattr(mod, "httpx2", None) or getattr(mod, "httpx", None)
    if module is not None:
        return module
    try:
        return importlib.import_module("httpx2")
    except ModuleNotFoundError:
        return importlib.import_module("httpx")


@asynccontextmanager
async def streamable_http_client(
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
    sse_read_timeout: float = 300.0,
) -> Any:
    """Open an MCP Streamable HTTP client session under either SDK generation.

    The SDK changed this transport's shape between 1.x and 2.x:

    * **1.x** — ``streamablehttp_client(url, headers=..., timeout=...,
      sse_read_timeout=...)`` yields a 3-tuple
      ``(read_stream, write_stream, get_session_id)``.
    * **2.x** — ``streamable_http_client(url, http_client=...)`` yields a
      2-tuple ``(read_stream, write_stream)``; the headers and timeouts move
      onto the ``httpx`` client the caller supplies.

    This wrapper hides both differences and always yields the 1.x 3-tuple
    shape, so the caller's ``async with`` body is identical on both.
    """
    from mcp.client import streamable_http as mod

    client_factory = getattr(mod, "streamablehttp_client", None)
    if client_factory is not None:
        async with client_factory(
            url,
            headers=headers,
            timeout=timeout,
            sse_read_timeout=sse_read_timeout,
        ) as (read_stream, write_stream, get_session_id):
            yield read_stream, write_stream, get_session_id
        return

    # mcp 2.x: build the HTTP client ourselves so the headers and the
    # timeouts reach the transport, then adapt the 2-tuple yield. The client
    # type is whatever the SDK builds its own transports with -- ``httpx2``
    # on mcp 2.x, ``httpx`` on 1.x -- so resolve it from the SDK.
    httpx = _sdk_http_module()

    from mcp.shared._httpx_utils import create_mcp_http_client

    http_client = create_mcp_http_client(
        headers=headers,
        timeout=httpx.Timeout(timeout, read=sse_read_timeout),
    )
    async with http_client:
        async with mod.streamable_http_client(url, http_client=http_client) as (
            read_stream,
            write_stream,
        ):
            yield read_stream, write_stream, (lambda: None)
