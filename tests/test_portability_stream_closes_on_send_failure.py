"""The export stream closes its generator, and so its transaction, when a send fails."""

from __future__ import annotations

import asyncio
import contextlib
import types

import pytest

from mnemos.api.routes.portability import _ClosingStreamingResponse


def test_send_failure_closes_the_body_generator() -> None:
    closed: list[bool] = []

    async def body():
        try:
            yield b"first"
            yield b"second"
        finally:
            closed.append(True)

    async def send(message: dict) -> None:
        if message["type"] == "http.response.body":
            raise OSError("client went away")

    async def scenario() -> None:
        response = _ClosingStreamingResponse(body())
        with pytest.raises(OSError):
            await response.stream_response(send)
        assert closed == [True]

    asyncio.run(scenario())


def test_normal_completion_closes_once() -> None:
    closed: list[bool] = []

    async def body():
        try:
            yield b"only"
        finally:
            closed.append(True)

    async def send(message: dict) -> None:
        return None

    async def scenario() -> None:
        await _ClosingStreamingResponse(body()).stream_response(send)
        assert closed == [True]

    asyncio.run(scenario())


def test_non_generator_body_is_left_alone() -> None:
    async def send(message: dict) -> None:
        return None

    async def scenario() -> None:
        response = _ClosingStreamingResponse(iter([b"x"]))
        await response.stream_response(send)

    asyncio.run(scenario())
    _ = (contextlib, types)
