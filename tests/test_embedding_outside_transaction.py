"""Routes embed text before they open a store transaction, never inside one."""

from __future__ import annotations

import ast
from pathlib import Path

import mnemos.api.routes.memories as memories_routes


def _opens_transaction(node: ast.AsyncWith) -> bool:
    return any(
        isinstance(item.context_expr, ast.Call)
        and isinstance(item.context_expr.func, ast.Attribute)
        and item.context_expr.func.attr == "transactional"
        for item in node.items
    )


def _embedding_calls(node: ast.AST) -> list[int]:
    return [
        call.lineno
        for call in ast.walk(node)
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "_get_embedding"
    ]


def test_memory_routes_embed_before_opening_a_transaction() -> None:
    tree = ast.parse(Path(memories_routes.__file__).read_text(encoding="utf-8"))
    assert _embedding_calls(tree), "the routes are expected to embed text"
    inside = [
        line
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncWith) and _opens_transaction(node)
        for line in _embedding_calls(node)
    ]
    assert inside == []
