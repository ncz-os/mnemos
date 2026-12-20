"""MCP source-intake tools backed by the REST API."""

from __future__ import annotations

from typing import Any

from mnemos.core.injection_defense import defend as _frame
from ._runtime import _rest_delete, _rest_get, _rest_post, _tool, user_from_context


def _namespace(namespace: str | None) -> str | None:
    user = user_from_context()
    if user is None:
        if namespace is not None:
            raise ValueError("a principal is required to name a namespace")
        return None
    if user.role != "root" and namespace not in (None, user.namespace):
        raise ValueError("cross-namespace source access requires root")
    return namespace or user.namespace


def _frame_source(value: Any) -> Any:
    if isinstance(value, dict):
        for key in ("title", "last_error"):
            if isinstance(value.get(key), str):
                value[key] = _frame(value[key])
        if isinstance(value.get("sources"), list):
            value["sources"] = [_frame_source(row) for row in value["sources"]]
    return value


async def tool_intake_list_sources(namespace: str | None = None, limit: int = 50) -> dict[str, Any]:
    scope = _namespace(namespace)
    return _frame_source(await _rest_get("/v1/intake/sources", {"limit": max(1, min(int(limit), 200)), **({"namespace": scope} if scope else {})}))


async def tool_intake_get_source(source_id: str) -> dict[str, Any]:
    return _frame_source(await _rest_get(f"/v1/intake/sources/{source_id}"))


async def tool_intake_pull_source(source_id: str) -> dict[str, Any]:
    return _frame_source(await _rest_post(f"/v1/intake/sources/{source_id}/pull", {}))


async def tool_intake_register_source(source_id: str, connector: str, config: dict[str, Any], namespace: str | None = None) -> dict[str, Any]:
    scope = _namespace(namespace)
    return _frame_source(await _rest_post("/v1/intake/sources", {
        "source_id": source_id, "connector": connector, "config": config, "namespace": scope,
    }))


async def tool_intake_unregister_source(source_id: str) -> dict[str, Any]:
    return await _rest_delete(f"/v1/intake/sources/{source_id}")


TOOLS = {
    "intake_list_sources": _tool("List registered intake sources", {"namespace": {"type": ["string", "null"]}, "limit": {"type": "integer"}}, [], tool_intake_list_sources),
    "intake_get_source": _tool("Get one intake source", {"source_id": {"type": "string"}}, ["source_id"], tool_intake_get_source),
    "intake_pull_source": _tool("Pull an intake source now", {"source_id": {"type": "string"}}, ["source_id"], tool_intake_pull_source),
    "intake_register_source": _tool("Register an intake source", {"source_id": {"type": "string"}, "connector": {"type": "string"}, "config": {"type": "object"}, "namespace": {"type": ["string", "null"]}}, ["source_id", "connector", "config"], tool_intake_register_source),
    "intake_unregister_source": _tool("Unregister an intake source", {"source_id": {"type": "string"}}, ["source_id"], tool_intake_unregister_source),
}
