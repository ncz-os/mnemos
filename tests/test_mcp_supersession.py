from unittest.mock import AsyncMock

import pytest

from mnemos.mcp.stdio import _memory_text
from mnemos.mcp.tools import TOOL_REGISTRY
from mnemos.mcp.tools import memory


@pytest.mark.asyncio
async def test_schema_and_filter_passthrough(monkeypatch):
    for name, required in (
        ("supersede_memory", ["memory_id", "superseded_by"]),
        ("unsupersede_memory", ["memory_id"]),
    ):
        assert TOOL_REGISTRY[name]["required"] == required
    for name in ("search_memories", "list_memories"):
        field = TOOL_REGISTRY[name]["parameters"]["exclude_superseded"]
        assert field == {"type": "boolean", "default": False}
    post = AsyncMock()
    get = AsyncMock()
    monkeypatch.setattr(memory, "_rest_post", post)
    monkeypatch.setattr(memory, "_rest_get", get)
    await memory.tool_search_memories("test", exclude_superseded=True)
    await memory.tool_list_memories(exclude_superseded=True)
    assert post.await_args.args[1]["exclude_superseded"] is True
    assert get.await_args.kwargs["params"]["exclude_superseded"] is True


def test_text_banner():
    row = {
        "content": "old",
        "superseded_by": "new",
        "superseded_at": "2026-12-21",
        "superseded_reason": "new decision",
    }
    for name, result in (
        ("get_memory", row),
        ("list_memories", {"memories": [row]}),
        ("search_memories", {"memories": [row]}),
    ):
        assert _memory_text(name, result).splitlines()[0] == "SUPERSEDED on 2026-12-21 by new: new decision"
    assert _memory_text("get_memory", {"content": "current"}).startswith("{")
