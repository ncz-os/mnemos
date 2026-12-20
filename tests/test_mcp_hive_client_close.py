"""The shared Hive bus client has a shutdown owner."""

from __future__ import annotations

import asyncio

import httpx

from mnemos.mcp.tools import hive


def test_close_client_detaches_and_closes() -> None:
    async def scenario() -> None:
        client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200)))
        hive._CLIENT = client
        await hive.close_client()
        assert hive._CLIENT is None
        assert client.is_closed

    asyncio.run(scenario())


def test_close_client_without_a_client_is_a_no_op() -> None:
    async def scenario() -> None:
        hive._CLIENT = None
        await hive.close_client()
        assert hive._CLIENT is None

    asyncio.run(scenario())
