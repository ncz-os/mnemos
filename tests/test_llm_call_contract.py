"""Public usage outcomes for add-ons calling mnemos.llm.call."""

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mnemos import llm


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ({"status": "success"}, "ok"),
        ({"status": "error"}, "err"),
        (RuntimeError("provider unavailable"), "err"),
        (TimeoutError(), "timeout"),
    ],
)
async def test_call_records_routing_outcome(monkeypatch, response, expected):
    pantheon = ModuleType("mnemos.domain.pantheon")
    pantheon.triage = SimpleNamespace(recommend=AsyncMock(return_value={"provider": "local", "id": "model"}))
    engine_module = ModuleType("mnemos.domain.graeae.engine")
    route = AsyncMock()
    engine_module.get_graeae_engine = lambda: SimpleNamespace(route=route)
    monkeypatch.setitem(sys.modules, pantheon.__name__, pantheon)
    monkeypatch.setitem(sys.modules, engine_module.__name__, engine_module)
    monkeypatch.setattr(llm, "is_extra_installed", lambda name: True)
    record = AsyncMock(return_value=SimpleNamespace(id=1))
    monkeypatch.setattr(llm, "_record_usage", record)

    if isinstance(response, Exception):
        route.side_effect = response
        with pytest.raises(type(response)):
            await llm.call({"prompt": "hello"})
    else:
        route.return_value = response
        await llm.call({"prompt": "hello"})

    record.assert_awaited_once()
    assert record.await_args.args[0].outcome == expected
