"""Render docs/MCP_TOOLS.md parameter tables from the live TOOL_REGISTRY.

The registry lives in ``mnemos/mcp/tools/__init__.py``; the domain modules
(``memory.py``, ``kg.py``, ``dag.py``, ``models.py``, ``graeae.py``,
``deletions.py``, ``kronos.py``) build it with ``_tool(description,
parameters, required, handler)``.

Because the extras-filtered registry (``is_extra_installed``) differs
per environment — ``pantheon`` and ``graeae`` are commonly absent — this
script resolves every domain module (importing it directly when its
optional dependencies are present, or parsing its source with ``ast``
against the real ``_runtime`` constants when they are not) so the full
34-tool set is available.

The script only renders per-tool parameter tables. It replaces the table
that sits immediately after each ``## <tool>`` heading; the prose, write-tool
flag, returns line, and example call stay in the static doc.

Usage:
    python3 scripts/gen_mcp_tools_doc.py            # regenerate tables in docs/MCP_TOOLS.md
    python3 scripts/gen_mcp_tools_doc.py --check    # exit 1 if doc lists wrong tool names
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_PATH = REPO_ROOT / "docs" / "MCP_TOOLS.md"
TOOLS_DIR = REPO_ROOT / "mnemos" / "mcp" / "tools"

GROUPS = [
    ("Memory tools", "memory.py"),
    ("PINAKES wiki tools", "pinakes.py"),
    ("Knowledge graph tools", "kg.py"),
    ("Versioning (DAG) tools", "dag.py"),
    ("Model tools", "models.py"),
    ("Consultation tools", "graeae.py"),
    ("Deletion log tools", "deletions.py"),
    ("Source intake tools", "intake.py"),
    ("Observability (KRONOS) tools", "kronos.py"),
]

GROUP_NAMES = [name for name, _ in GROUPS]


def _type_label(prop: object) -> str:
    """Render a JSON-schema fragment as a short type label."""
    if not isinstance(prop, dict):
        return "?"
    if "anyOf" in prop or "oneOf" in prop:
        branches = prop.get("anyOf") or prop.get("oneOf") or []
        types: list[str] = []
        for branch in branches:
            if isinstance(branch, dict) and "type" in branch:
                t = branch["type"]
                if t == "null":
                    types.append("null")
                elif t == "array":
                    items = branch.get("items") or {}
                    item_type = items.get("type", "?") if isinstance(items, dict) else "?"
                    types.append(f"array[{item_type}]")
                else:
                    types.append(str(t))
        if types:
            return " | ".join(types)
        return "?"
    t = prop.get("type", "?")
    if "enum" in prop:
        enum = ", ".join(repr(v) for v in prop["enum"])
        return f"{t} (`{enum}`)"
    if t == "array":
        items = prop.get("items") or {}
        item_type = items.get("type", "?") if isinstance(items, dict) else "?"
        return f"array[{item_type}]"
    return str(t)


def _default_label(prop: object) -> str:
    if isinstance(prop, dict) and "default" in prop:
        val = prop["default"]
        if isinstance(val, str):
            return f"`{val}`"
        return str(val)
    return "—"


def _escape_cell(text: str) -> str:
    """Escape pipe characters inside a markdown table cell."""
    return text.replace("|", "\\|")


def _parse_module_tools(
    path: Path,
    constants: dict[str, object],
    handler_stubs: dict[str, object],
) -> dict[str, dict]:
    """Parse ``TOOLS = {...}`` from *path* and extract ``_tool`` call data.

    The call arguments are evaluated node-by-node (literals, names, lists,
    dicts, star-unpack) against *constants* and *handler_stubs* — no
    ``eval`` of compiled source.
    """
    tree = ast.parse(path.read_text())
    result: dict[str, dict] = {}
    for node in tree.body:
        value = None
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "TOOLS":
                    value = node.value
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id == "TOOLS":
                value = node.value
        if value is None or not isinstance(value, ast.Dict):
            continue
        for key_node, val_node in zip(value.keys, value.values):
            if not isinstance(key_node, ast.Constant) or not isinstance(key_node.value, str):
                continue
            if not isinstance(val_node, ast.Call):
                continue
            try:
                args = [_eval_node(a, constants, handler_stubs) for a in val_node.args]
            except Exception:
                continue
            if len(args) < 3 or not isinstance(args[0], str):
                continue
            description, params, required = args[0], args[1], args[2]
            if not isinstance(params, dict) or not isinstance(required, list):
                continue
            result[key_node.value] = {
                "description": description,
                "parameters": params,
                "required": required,
                "handler": args[3] if len(args) > 3 else None,
            }
    return result


def _make_synthetic_handler(name: str, module_name: str) -> object:
    """Build a stub callable carrying the correct ``__module__``.

    Defined at module level (not inside ``resolve_registry``) so that
    ``name`` inside the sibling ``_parse_module_tools`` resolves from
    ``__main__`` rather than as a closure over the loop variable.
    """

    def _handler(*_args: object, **_kwargs: object) -> None:
        raise NotImplementedError("synthetic handler")

    _handler.__module__ = f"mnemos.mcp.tools.{module_name}"
    _handler.__name__ = name
    return _handler


def _resolve_attribute(value_node: ast.expr, attr: str, constants: dict[str, object]) -> object:
    """Resolve ``value.attr`` against the runtime and local constants.

    ``ast.Attribute`` nodes carry ``.attr`` and ``.value`` (not ``.id``).
    The value is almost always a module import (``mnemos.persistence.types``)
    or a local constant. We resolve the leaf name against the real runtime
    modules and then take the named attribute.
    """
    import mnemos.mcp.tools._runtime as _rt

    # The base is a direct local constant name (e.g. ``SOMETHING.MAX``).
    if isinstance(value_node, ast.Name):
        base = value_node.id
        if base in constants and hasattr(constants[base], attr):
            return getattr(constants[base], attr)
        # Fall back to the runtime module.
        if hasattr(_rt, base):
            val = getattr(_rt, base)
            if hasattr(val, attr):
                return getattr(val, attr)
    # The base is a chained attribute (e.g. ``mod.const.MAX``).
    if isinstance(value_node, ast.Attribute):
        leaf = value_node.attr
        if hasattr(_rt, leaf):
            val = getattr(_rt, leaf)
            if hasattr(val, attr):
                return getattr(val, attr)
    raise TypeError(f"unresolvable attribute {attr} on schema base")


def _eval_node(
    node: ast.expr,
    constants: dict[str, object],
    handler_stubs: dict[str, object],
) -> object:
    """Evaluate one AST expression to a Python value (no ``eval``).

    Handles the node shapes used by the tool schemas: ``Constant``,
    ``Name``, ``List``, ``Dict``, ``Tuple``, ``Set``, ``Attribute``
    (resolved against the real runtime modules), and ``BinOp`` (for
    constants like ``MCP_KRONOS_HOURS_AHEAD_MAX = 24 * 30``).
    """
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in constants:
            return constants[node.id]
        if node.id in handler_stubs:
            return handler_stubs[node.id]
        raise NameError(f"name not bound: {node.id}")
    if isinstance(node, ast.List):
        return [_eval_node(el, constants, handler_stubs) for el in node.elts]
    if isinstance(node, ast.Tuple):
        return tuple(_eval_node(el, constants, handler_stubs) for el in node.elts)
    if isinstance(node, ast.Set):
        return {_eval_node(el, constants, handler_stubs) for el in node.elts}
    if isinstance(node, ast.Dict):
        out: dict = {}
        for k, v in zip(node.keys, node.values):
            if k is None:
                # ``{**expr}`` — star-unpack a schema fragment (used with
                # ``_nullable_schema`` in memory.py).
                star = _eval_node(v, constants, handler_stubs)
                if isinstance(star, dict):
                    out.update(star)
                continue
            out[_eval_node(k, constants, handler_stubs)] = _eval_node(v, constants, handler_stubs)
        return out
    if isinstance(node, ast.Attribute):
        return _resolve_attribute(node.value, node.attr, constants)
    if isinstance(node, ast.Call):
        # Schema-building helpers used in the fallback path, e.g.
        # ``_nullable_schema({"type": "string"})`` from ``_runtime`` and
        # ``list(_SEARCH_MODES)`` (the ``list`` built-in). Resolve the
        # callable against the real runtime module, a builtin, or the
        # constants namespace, then apply it to the evaluated arguments.
        import builtins as _builtins
        from mnemos.mcp.tools import _runtime as _rt

        func_name = ""
        if isinstance(node.func, ast.Name):
            func_name = node.func.id
        elif isinstance(node.func, ast.Attribute):
            func_name = node.func.attr
        func = None
        if func_name in ("_nullable_schema", "copy", "deepcopy") and hasattr(_rt, func_name):
            func = getattr(_rt, func_name)
        elif func_name in constants:
            func = constants[func_name]
        elif hasattr(_builtins, func_name):
            func = getattr(_builtins, func_name)
        if func is None or not callable(func):
            raise TypeError(f"unresolvable call in schema: {func_name}")
        positional = [_eval_node(a, constants, handler_stubs) for a in node.args]
        keyword = {
            kw.arg: _eval_node(kw.value, constants, handler_stubs)
            for kw in node.keywords
            if kw.arg is not None
        }
        return func(*positional, **keyword)
    if isinstance(node, ast.BinOp):
        left = _eval_node(node.left, constants, handler_stubs)
        right = _eval_node(node.right, constants, handler_stubs)
        if isinstance(node.op, ast.Add):
            return left + right
        if isinstance(node.op, ast.Sub):
            return left - right
        if isinstance(node.op, ast.Mult):
            return left * right
        if isinstance(node.op, ast.Div):
            return left / right
        if isinstance(node.op, ast.Mod):
            return left % right
        raise TypeError(f"unsupported binary op in schema: {type(node.op).__name__}")
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        return -_eval_node(node.operand, constants, handler_stubs)
    raise TypeError(f"unsupported AST node in schema: {type(node).__name__}")


_MISSING = object()


def _collect_literal_node(node: ast.expr) -> object:
    """Collect a module-level constant value from its AST expression.

    Supports literals (``ast.Constant``), lists/tuples/sets/dicts, and
    binary/unary arithmetic (for constants like ``MCP_KRONOS_HOURS_AHEAD_MAX
    = 24 * 30``). Returns ``_MISSING`` for anything that is not a plain
    constant (e.g. a compiled ``re.compile(...)`` call or an ``import``
    alias), so non-constant names are left out of the evaluation namespace.
    """
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.List):
        return [_collect_literal_node(el) for el in node.elts]
    if isinstance(node, ast.Tuple):
        return tuple(_collect_literal_node(el) for el in node.elts)
    if isinstance(node, ast.Set):
        return {_collect_literal_node(el) for el in node.elts}
    if isinstance(node, ast.Dict):
        out: dict = {}
        for k, v in zip(node.keys, node.values):
            if k is None:
                return _MISSING
            out[_collect_literal_node(k)] = _collect_literal_node(v)
        return out
    if isinstance(node, ast.BinOp):
        left = _collect_literal_node(node.left)
        right = _collect_literal_node(node.right)
        if left is _MISSING or right is _MISSING:
            return _MISSING
        if isinstance(node.op, ast.Add):
            return left + right
        if isinstance(node.op, ast.Sub):
            return left - right
        if isinstance(node.op, ast.Mult):
            return left * right
        if isinstance(node.op, ast.Div):
            return left / right
        if isinstance(node.op, ast.Mod):
            return left % right
        return _MISSING
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        val = _collect_literal_node(node.operand)
        return _MISSING if val is _MISSING else -val
    return _MISSING


def resolve_registry() -> dict[str, dict]:
    """Resolve the full 34-tool registry.

    Each domain module is imported directly when its optional dependencies
    are present. Modules whose optional extra is missing fall back to
    ``ast`` parsing evaluated against the real ``_runtime`` constants plus
    synthetic handler stubs carrying the correct ``__module__``.
    """
    sys.path.insert(0, str(REPO_ROOT))
    from mnemos.mcp.tools import _runtime

    # Module-level constants that feed into schema dicts. They are either
    # imported from ``_runtime`` or defined locally in each domain module.
    # The MAX_TAG* / METADATA_EQ* values come from the domain/persistence
    # modules imported by ``memory.py``; resolve them from the real modules
    # so the AST fallback works without installing those extras.
    schema_constants: dict[str, object] = {}
    for attr in (
        "MCP_BULK_CREATE_MAX_ITEMS",
        "MCP_DEFAULT_LIMIT_MAX",
        "MCP_TIMELINE_LIMIT_MAX",
        "MCP_OFFSET_MAX",
        "MCP_KRONOS_HOURS_AHEAD_MAX",
    ):
        if hasattr(_runtime, attr):
            schema_constants[attr] = getattr(_runtime, attr)
    try:
        import mnemos.domain.models as _domain_models
        import mnemos.persistence.types as _persistence_types

        for attr in ("MAX_TAGS_PER_REQUEST", "MAX_TAG_LENGTH"):
            if hasattr(_domain_models, attr):
                schema_constants[attr] = getattr(_domain_models, attr)
        for attr in ("METADATA_EQ_MAX_KEYS", "METADATA_EQ_VALUE_MAX_LENGTH"):
            if hasattr(_persistence_types, attr):
                schema_constants[attr] = getattr(_persistence_types, attr)
    except Exception:
        pass

    registry: dict[str, dict] = {}
    for _group, module_file in GROUPS:
        module_name = module_file[:-3]
        path = TOOLS_DIR / module_file
        try:
            mod = __import__(f"mnemos.mcp.tools.{module_name}", fromlist=["TOOLS"])
            registry.update(mod.TOOLS)
            continue
        except Exception:
            pass

        # Collect module-local literal constants (e.g. MAX_TAGS_PER_REQUEST,
        # METADATA_EQ_MAX_KEYS, MCP_KRONOS_HOURS_AHEAD_MAX, _SEARCH_MODES).
        constants: dict[str, object] = dict(schema_constants)
        tree = ast.parse(path.read_text())
        for node in tree.body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and (
                        target.id.isupper() or target.id.startswith("_")
                    ):
                        val = _collect_literal_node(node.value)
                        if val is not _MISSING:
                            constants[target.id] = val

        # Synthetic handler stubs so the parsed registry can be grouped by
        # owning module without importing the module (whose optional extra
        # is missing).
        handler_stubs: dict[str, object] = {}
        for node in tree.body:
            if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
                handler_stubs[node.name] = _make_synthetic_handler(
                    node.name, module_name
                )

        registry.update(_parse_module_tools(path, constants, handler_stubs))
    return registry


def render_tool_table(info: dict) -> str:
    """Render the parameter table for one tool."""
    params = info.get("parameters", {}) or {}
    required = set(info.get("required") or [])
    lines = ["| Parameter | Type | Required | Default |",
             "|---|---|---|---|"]
    if params:
        for pname, prop in params.items():
            req = "yes" if pname in required else "no"
            lines.append(
                f"| `{pname}` | {_escape_cell(_type_label(prop))} | {req} | {_escape_cell(_default_label(prop))} |"
            )
    else:
        lines.append("| *(none)* | — | — | — |")
    return "\n".join(lines)


def check_doc(registry: dict[str, dict]) -> int:
    """Compare the doc's ``## name`` headers against the registry."""
    doc = DOCS_PATH.read_text() if DOCS_PATH.exists() else ""
    headers = set(re.findall(r"^##\s+`([a-z0-9_]+)`\s*$", doc, re.M))
    registered = set(registry)
    missing = registered - headers
    unknown = headers - registered
    if missing:
        print(f"missing from doc: {sorted(missing)}", file=sys.stderr)
    if unknown:
        print(f"not registered: {sorted(unknown)}", file=sys.stderr)
    return 1 if (missing or unknown) else 0


# One capture group: group(1) is the tool name (test_tool_header_regex_has_capture_group).
_TOOL_HEADER_RE = re.compile(r"^## `([a-z0-9_]+)`\s*$", re.M)


def _is_table_line(line: str) -> bool:
    stripped = line.strip()
    return stripped.startswith("|") and stripped.endswith("|")


def _replace_tool_table(
    lines: list[str], start: int, tool_name: str, registry: dict
) -> tuple[str, int]:
    """Replace the table that follows *tool_name*'s header.

    Returns ``(replacement_text, next_index)`` where ``replacement_text`` is
    the blank lines between header and table, the freshly rendered table and a
    trailing blank line, and ``next_index`` points just past the old table.

    The header and its parameter table must be adjacent: only blank lines may
    sit between them, and the table must be present and contiguous. A missing
    or interrupted table raises ``ValueError`` — a deterministic failure before
    any write, never a silent corruption of the doc.
    """
    j = start
    prefix = ""
    while j < len(lines) and lines[j].strip() == "":
        prefix += lines[j]
        j += 1
    if j >= len(lines) or not _is_table_line(lines[j].rstrip("\n")):
        raise ValueError(
            f"tool `{tool_name}`: expected parameter table immediately after "
            "its ## header (only blank lines may separate them)"
        )
    while j < len(lines) and _is_table_line(lines[j].rstrip("\n")):
        j += 1
    return prefix + render_tool_table(registry[tool_name]) + "\n", j


def regenerate(registry: dict[str, dict]) -> int:
    """Replace each tool's parameter table in docs/MCP_TOOLS.md.

    For each ``## <tool>`` heading, skip blank lines and any existing
    markdown table block (header + separator + rows), then write the
    freshly rendered table followed by a blank line.
    """
    doc = DOCS_PATH.read_text() if DOCS_PATH.exists() else ""
    start_marker = "<!-- BEGIN GENERATED TOOLS -->"
    end_marker = "<!-- END GENERATED TOOLS -->"
    start_idx = doc.find(start_marker)
    end_idx = doc.find(end_marker)
    # Require both markers in order before any write
    if start_idx == -1 or end_idx == -1 or end_idx <= start_idx:
        print("ERROR: docs/MCP_TOOLS.md missing or misordered generator markers", file=sys.stderr)
        return 1

    generated_start = start_idx + len(start_marker)
    generated_end = end_idx
    generated_section = doc[generated_start:generated_end]

    # Use exact header parser for validation
    headers = set(_TOOL_HEADER_RE.findall(generated_section))
    registry_names = set(registry)
    if headers != registry_names:
        missing = sorted(registry_names - headers)
        unknown = sorted(headers - registry_names)
        print(
            f"ERROR: tool name mismatch between registry and docs/MCP_TOOLS.md",
            file=sys.stderr,
        )
        if missing:
            print(f"  missing from doc: {missing}", file=sys.stderr)
        if unknown:
            print(f"  unknown in doc: {unknown}", file=sys.stderr)
        print(
            "Manual step required: add/remove tool sections in docs/MCP_TOOLS.md "
            "between the BEGIN/END GENERATED TOOLS markers, then re-run.",
            file=sys.stderr,
        )
        return 1

    # Regenerate tables only within the generated section
    lines = generated_section.splitlines(keepends=True)
    out_lines: list[str] = []
    i = 0
    replaced = 0
    try:
        while i < len(lines):
            line = lines[i]
            m = _TOOL_HEADER_RE.match(line)
            if m is None:
                # Non-header line: pass through untouched. ``tool`` is bound
                # only inside the header branch, so nothing leaks across.
                out_lines.append(line)
                i += 1
                continue
            tool = m.group(1)
            out_lines.append(line)
            replacement, i = _replace_tool_table(lines, i + 1, tool, registry)
            out_lines.append(replacement)
            replaced += 1
    except ValueError as exc:
        print(f"ERROR: malformed generated section: {exc}", file=sys.stderr)
        return 1

    new_generated_section = "".join(out_lines)
    new_doc = doc[:generated_start] + new_generated_section + doc[generated_end:]
    DOCS_PATH.write_text(new_doc)
    print(f"wrote {DOCS_PATH} ({replaced} tables)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail if docs/MCP_TOOLS.md lists tools that differ from the registry",
    )
    args = parser.parse_args()

    registry = resolve_registry()
    if not registry:
        print("ERROR: could not resolve TOOL_REGISTRY", file=sys.stderr)
        return 1

    if args.check:
        return check_doc(registry)
    return regenerate(registry)


if __name__ == "__main__":
    raise SystemExit(main())
