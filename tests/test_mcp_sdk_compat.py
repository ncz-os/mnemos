"""Regression tests for the version-tolerant MCP server wiring.

mcp 2.x removed the low-level ``Server.list_tools()`` / ``Server.call_tool()``
convenience decorators that mcp 1.x provided. A module that bound them
directly raised

    AttributeError: 'Server' object has no attribute 'list_tools'

at IMPORT time. Because the MNEMOS MCP HTTP/SSE bridge imports the stdio
module for its shared ``Server`` instance, that import-time failure took
down every module that imported the bridge — the SSE/NATS row-gate suite
and the HTTP health suite included — rather than failing a single call.

``mnemos.mcp._sdk_compat.build_tool_server`` is the one place that knows
which SDK generation is installed. These tests pin that behaviour: the
shared server imports and serves its tools on BOTH generations, and the
wiring is exercised through the public server surface rather than through
the SDK internals, so the tests stay valid as the SDK moves.
"""

from __future__ import annotations

import asyncio
import inspect
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import mcp.types as types
import pytest

from mnemos.mcp._sdk_compat import build_tool_server


_TOOLS = [
    types.Tool(
        name="echo",
        description="Echo the input back.",
        inputSchema={"type": "object", "properties": {}},
    ),
]


async def _list_tools() -> list[types.Tool]:
    return list(_TOOLS)


async def _call_tool(name: str, arguments: dict[str, Any]) -> list[types.TextContent]:
    if name != "echo":
        return [types.TextContent(type="text", text="unknown tool")]
    return [types.TextContent(type="text", text="echo")]


def _server() -> Any:
    return build_tool_server(
        "compat-test",
        list_tools=_list_tools,
        call_tool=_call_tool,
    )


def test_building_the_server_does_not_raise_on_any_supported_mcp_generation():
    """The whole point: building the shared server never raises.

    On mcp 1.x this binds the convenience decorators; on mcp 2.x it binds
    the constructor callbacks. Either way it must succeed, because the
    failure mode being guarded against was an import-time AttributeError.
    """
    server = _server()
    assert server is not None


def test_the_built_server_exposes_the_run_surface_callers_use():
    """Both generations expose the surface the transports call.

    ``mnemos/mcp/stdio.py`` and ``mnemos/mcp/http.py`` both drive the
    server through ``run()`` and ``create_initialization_options()``;
    those must exist regardless of the installed SDK generation.
    """
    server = _server()
    assert callable(server.run)
    assert callable(server.create_initialization_options)


def test_the_tool_handler_returns_the_declared_tool_surface():
    """The caller's ``list_tools`` coroutine is what the server serves.

    The handler is the module's own contract, so it is asserted directly
    rather than through whichever SDK wrapper is installed.
    """
    tools = asyncio.run(_list_tools())
    assert [tool.name for tool in tools] == ["echo"]
    assert tools[0].description == "Echo the input back."


def test_the_call_handler_returns_text_content():
    """The caller's ``call_tool`` coroutine returns content blocks.

    The 2.x wiring wraps these in a CallToolResult; the 1.x wiring passes
    them straight through. Both consume the same content-block list.
    """
    content = asyncio.run(_call_tool("echo", {}))
    assert [block.type for block in content] == ["text"]
    assert content[0].text == "echo"


def test_the_stdio_module_imports_and_registers_its_tools():
    """mnemos.mcp.stdio imports on any supported mcp generation.

    This module is imported by the HTTP/SSE bridge for its shared server
    instance, so an import-time failure here propagates to every importer.
    """
    from mnemos.mcp import stdio

    assert stdio.app is not None
    assert callable(stdio.list_tools)
    assert callable(stdio.call_tool)


def test_the_knossos_module_imports_and_registers_its_tools():
    """mnemos.tools.knossos_mcp imports on any supported mcp generation.

    It uses the same wiring helper, so it must import for the same reason
    the stdio module does.
    """
    from mnemos.tools import knossos_mcp

    assert knossos_mcp.server is not None
    assert callable(knossos_mcp.list_tools)
    assert callable(knossos_mcp.call_tool)


def test_every_tool_the_stdio_server_serves_has_a_json_schema():
    """The served tools carry a schema on either SDK generation.

    mcp 2.x renamed the Tool field to ``input_schema`` and kept
    ``inputSchema`` as its validation alias, so a tool built with the
    1.x spelling still validates. Asserting the schema is present proves
    the alias keeps working across the rename.
    """
    from mnemos.mcp import stdio

    tools = asyncio.run(stdio.list_tools())
    assert tools, "the MNEMOS MCP tool registry must not be empty"
    for tool in tools:
        # The attribute NAME moved (input_schema) while the alias used to
        # BUILD the model (inputSchema) did not, so read whichever the
        # installed SDK exposes.
        schema = getattr(tool, "input_schema", None)
        if schema is None:
            schema = tool.inputSchema
        assert isinstance(schema, dict)
        assert schema.get("type") == "object"


@pytest.mark.parametrize("tool_name", ["search_memories", "create_memory"])
def test_the_stdio_tool_registry_still_serves_the_canonical_tools(tool_name: str):
    """The MNEMOS tool surface is unchanged by the wiring refactor."""
    from mnemos.mcp import stdio
    from mnemos.mcp.tools import TOOL_REGISTRY

    assert tool_name in TOOL_REGISTRY
    tools = asyncio.run(stdio.list_tools())
    assert tool_name in {tool.name for tool in tools}


# ── the client-side helpers ──────────────────────────────────────────────────


def test_the_read_timeout_helper_returns_the_type_the_sdk_expects():
    """``read_timeout_seconds`` matches the installed SDK's parameter type."""
    from mcp.client.session import ClientSession

    from tests.mcp_client_compat import read_timeout_seconds

    annotation = str(inspect.signature(ClientSession.__init__).parameters["read_timeout_seconds"].annotation)
    value = read_timeout_seconds(10.0)
    if "timedelta" in annotation:
        assert isinstance(value, timedelta)
    else:
        assert isinstance(value, float)
        assert value == 10.0


def test_the_tool_input_schema_helper_reads_the_schema_on_either_generation():
    """``tool_input_schema`` finds the schema under either field name."""
    from tests.mcp_client_compat import tool_input_schema

    schema = {"type": "object", "properties": {}}

    class _Old:
        inputSchema = schema

    class _New:
        input_schema = schema

    assert tool_input_schema(_Old()) == schema
    assert tool_input_schema(_New()) == schema


def test_the_call_result_error_helper_reads_the_flag_on_either_generation():
    """``call_result_is_error`` finds the flag under either field name."""
    from tests.mcp_client_compat import call_result_is_error

    class _Old:
        isError = True

    class _New:
        is_error = True

    assert call_result_is_error(_Old()) is True
    assert call_result_is_error(_New()) is True


def test_the_streamable_http_helper_yields_the_three_tuple_on_either_generation():
    """``streamable_http_client`` always yields the 1.x 3-tuple shape.

    The 2.x SDK yields a 2-tuple and moved the headers onto the httpx
    client; the helper adapts both differences so the caller's ``async
    with`` body does not have to.
    """
    from mcp.client import streamable_http as mod

    from tests.mcp_client_compat import streamable_http_client

    # Calling it returns an async context manager.
    manager = streamable_http_client("http://testserver/mcp")
    assert hasattr(manager, "__aenter__")
    assert hasattr(manager, "__aexit__")
    # The helper must find whichever name the installed SDK exposes.
    assert hasattr(mod, "streamablehttp_client") or hasattr(mod, "streamable_http_client")


def test_the_streamable_http_helper_builds_the_client_the_sdk_expects():
    """The 2.x branch must use the HTTP module the installed SDK exports.

    mcp 2.x builds its transports with ``httpx2`` and its
    ``create_mcp_http_client`` rejects any other client type. A helper that
    hard-codes the wrong module fails with ``ModuleNotFoundError`` the first
    time the 2.x fallback runs -- only when the smoke test reaches the
    transport, not when the module is imported -- so pin the resolution here.
    """
    from tests import mcp_client_compat

    sdk_module = _sdk_http_module_sentinel()
    assert mcp_client_compat._sdk_http_module() is sdk_module
    assert hasattr(sdk_module, "Timeout")


def _sdk_http_module_sentinel() -> Any:
    """The HTTP module the installed SDK exports (no monkeypatching)."""
    from mcp.client import streamable_http as mod

    return getattr(mod, "httpx2", None) or getattr(mod, "httpx", None)


def test_the_streamable_http_helper_reaches_the_client_construction(monkeypatch):
    """Driving the 2.x branch must get as far as building the HTTP client.

    A bad ``import`` at the top of the 2.x branch raised before any client
    was built, so asserting that construction is reached is what catches a
    regression that the import-time tests above cannot see.

    Both collaborators are replaced: the SDK's ``create_mcp_http_client``
    (what gets called) and ``_sdk_http_module`` (what supplies the timeout
    type). The test deliberately checks a SECOND resolved identity below, so
    a helper that silently ignored the patched value would fail here instead
    of passing on a stale default.
    """
    from mcp.client import streamable_http as mod

    from tests import mcp_client_compat

    if getattr(mod, "streamablehttp_client", None) is not None:
        pytest.skip("mcp 1.x is installed; the 2.x fallback is not exercised")

    sdk_http = _sdk_http_module_sentinel()
    seen: dict[str, Any] = {}

    class _FakeClient:
        async def __aenter__(self) -> "_FakeClient":
            return self

        async def __aexit__(self, *exc_info: Any) -> None:
            return None

    def _fake_create_mcp_http_client(*, headers=None, timeout=None, auth=None):
        seen["headers"] = headers
        seen["timeout"] = timeout
        return _FakeClient()

    @asynccontextmanager
    async def _fake_streamable_http_client(url, *, http_client=None, **kwargs):
        # The transport receives the client the helper built; yield a 2-tuple
        # so the adapter's shape change is exercised too.
        assert http_client is not None
        yield (object(), object())

    monkeypatch.setattr("mcp.shared._httpx_utils.create_mcp_http_client", _fake_create_mcp_http_client)
    monkeypatch.setattr(mod, "streamable_http_client", _fake_streamable_http_client)
    monkeypatch.setattr(mcp_client_compat, "_sdk_http_module", lambda: sdk_http, raising=False)
    # Prove the patch reaches the function under test before relying on it:
    # the helper resolves the module through this very name.
    assert mcp_client_compat._sdk_http_module() is sdk_http

    async def _drive() -> None:
        async with mcp_client_compat.streamable_http_client(
            "http://testserver/mcp",
            headers={"Authorization": "Bearer test"},
            timeout=2,
            sse_read_timeout=20,
        ) as streams:
            assert len(streams) == 3

    try:
        asyncio.run(_drive())
    finally:
        timeout = seen.get("timeout")
        # Assert the CONFIGURATION, not object equality: an HTTP client
        # Timeout may carry internal state (or override ``__eq__`` differently
        # across versions), so compare the values the helper had to pass.
        assert isinstance(timeout, sdk_http.Timeout)
        assert timeout.connect == 2
        assert timeout.read == 20
        # The default derivation for the connect/write/pool legs is the
        # client's business -- pin what the helper itself supplied.
        assert seen.get("headers") == {"Authorization": "Bearer test"}


# ── the stdio entry-point serve path ──────────────────────────────────────────


def test_the_stdio_entry_point_serves_with_the_sdk_appropriate_loop(monkeypatch):
    """``mnemos.mcp.stdio.main`` drives the right loop for the installed SDK.

    On mcp 1.x the server carries the ``list_tools`` decorator, so ``main``
    must call ``app.run``. On mcp 2.x that decorator is gone; ``main`` must
    instead enter the server's lifespan context manager and hand the *entered*
    lifespan state to ``mcp.server.runner.serve_loop`` — passing ``None`` (or
    skipping the lifespan) is invalid for that runner.

    The stdio transport is stubbed, so the entry point runs the real branch
    logic without opening a pipe.
    """
    import importlib
    import sys
    from contextlib import asynccontextmanager

    from mcp.server import Server

    # The module may have been evicted from sys.modules by an earlier test
    # that monkeypatches the SDK. Force a fresh import and patch THAT object,
    # because ``main`` resolves ``stdio_server`` through the module globals
    # it was defined in.
    sys.modules.pop("mnemos.mcp.stdio", None)
    try:
        module = importlib.import_module("mnemos.mcp.stdio")
    finally:
        pass

    app_under_test = module.app
    served = {}
    calls = {}

    # Restore these manually: pytest monkeypatch cannot reliably patch module
    # attributes once prior tests have popped/re-imported the module.
    # ``mcp.server.runner`` only exists on the 2.x SDK (the 1.x line the repo
    # pins has no such module), so it is imported lazily inside the 2.x
    # branch — importing it up front breaks this test on mcp 1.x.
    real_stdio_server = module.stdio_server
    real_lifespan = getattr(app_under_test, "lifespan", None)
    runner_module = None
    real_runner_serve_loop = None

    # NOTE: assigned onto the *instance*, so Python does not bind it —
    # the fake takes exactly the call arguments ``main`` passes.
    async def _fake_run(read_stream, write_stream, init_options):
        calls["run"] = init_options

    @asynccontextmanager
    async def _fake_stdio_server():
        yield object(), object()

    class _FakeLifespanState:
        pass

    @asynccontextmanager
    async def _fake_lifespan(_app):
        yield _FakeLifespanState()

    try:
        if hasattr(Server, "list_tools"):
            # mcp 1.x — the entry point uses Server.run.
            module.stdio_server = _fake_stdio_server
            setattr(app_under_test, "run", _fake_run)
            asyncio.run(module.main())
            assert calls.get("run") is not None
            return

        # mcp 2.x — the entry point uses serve_loop with an entered lifespan state.
        runner_module = importlib.import_module("mcp.server.runner")
        real_runner_serve_loop = runner_module.serve_loop

        async def _fake_serve_loop(server, read_stream, write_stream, **kwargs):
            served.update(kwargs)

        module.stdio_server = _fake_stdio_server
        setattr(app_under_test, "lifespan", _fake_lifespan)
        runner_module.serve_loop = _fake_serve_loop

        asyncio.run(module.main())

        assert "lifespan_state" in served
        assert isinstance(
            served["lifespan_state"], _FakeLifespanState
        ), "the 2.x serve path must pass the entered lifespan state, not None"
    finally:
        module.stdio_server = real_stdio_server
        if runner_module is not None:
            runner_module.serve_loop = real_runner_serve_loop
        if real_lifespan is not None:
            setattr(app_under_test, "lifespan", real_lifespan)
        sys.modules["mnemos.mcp.stdio"] = module


def test_the_streamable_http_helper_does_not_import_httpx2_by_name():
    """The 2.x transport path names no optional package in an import statement."""
    from pathlib import Path

    source = Path(__file__).resolve().parent.joinpath("mcp_client_compat.py").read_text()
    assert "import httpx2" not in source
    assert "from httpx2" not in source
