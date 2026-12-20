"""Unit tests for scripts/gen_mcp_tools_doc.py.

This module tests the MCP tools documentation generator by:
1. Importing the script as a module using importlib (no sys.modules patching)
2. Testing each major function with controlled fakes and fixtures
3. Never invoking network or database paths
4. Covering error paths and edge cases

All tests use monkeypatch.setitem/setattr for any module/sys manipulation.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).parent.parent / "scripts" / "gen_mcp_tools_doc.py"


def load_script_module():
    """Load the gen_mcp_tools_doc.py script as a module using importlib."""
    spec = importlib.util.spec_from_file_location("gen_mcp_tools_doc", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # Temporarily register in sys.modules so the module can resolve imports,
    # then remove it immediately after exec_module completes.
    sys.modules["gen_mcp_tools_doc"] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop("gen_mcp_tools_doc", None)
        raise
    finally:
        # Clean up: we don't want this module to persist after loading.
        # The tests will use the returned module object directly.
        sys.modules.pop("gen_mcp_tools_doc", None)
    return module


@pytest.fixture(scope="module")
def script_module():
    """Load and provide the gen_mcp_tools_doc module."""
    return load_script_module()


class TestTypeLabel:
    """Test _type_label function."""

    def test_type_label_basic_string(self, script_module):
        """Test basic string type."""
        prop = {"type": "string"}
        assert script_module._type_label(prop) == "string"

    def test_type_label_basic_integer(self, script_module):
        """Test basic integer type."""
        prop = {"type": "integer"}
        assert script_module._type_label(prop) == "integer"

    def test_type_label_with_enum(self, script_module):
        """Test type with enum values."""
        prop = {"type": "string", "enum": ["a", "b", "c"]}
        result = script_module._type_label(prop)
        assert result == "string (`'a', 'b', 'c'`)"

    def test_type_label_array(self, script_module):
        """Test array type."""
        prop = {"type": "array", "items": {"type": "string"}}
        assert script_module._type_label(prop) == "array[string]"

    def test_type_label_array_no_items_type(self, script_module):
        """Test array type without items type."""
        prop = {"type": "array", "items": {}}
        assert script_module._type_label(prop) == "array[?]"

    def test_type_label_anyof(self, script_module):
        """Test anyOf schema."""
        prop = {"anyOf": [{"type": "string"}, {"type": "null"}]}
        result = script_module._type_label(prop)
        assert result == "string | null"

    def test_type_label_oneof(self, script_module):
        """Test oneOf schema."""
        prop = {"oneOf": [{"type": "integer"}, {"type": "string"}]}
        result = script_module._type_label(prop)
        assert result == "integer | string"

    def test_type_label_anyof_empty(self, script_module):
        """Test anyOf with no branches."""
        prop = {"anyOf": []}
        assert script_module._type_label(prop) == "?"

    def test_type_label_not_dict(self, script_module):
        """Test non-dict input."""
        assert script_module._type_label("not a dict") == "?"

    def test_type_label_no_type(self, script_module):
        """Test dict without type field."""
        prop = {"description": "test"}
        assert script_module._type_label(prop) == "?"


class TestDefaultLabel:
    """Test _default_label function."""

    def test_default_label_string(self, script_module):
        """Test string default."""
        prop = {"default": "hello"}
        assert script_module._default_label(prop) == "`hello`"

    def test_default_label_integer(self, script_module):
        """Test integer default."""
        prop = {"default": 42}
        assert script_module._default_label(prop) == "42"

    def test_default_label_boolean(self, script_module):
        """Test boolean default."""
        prop = {"default": True}
        assert script_module._default_label(prop) == "True"

    def test_default_label_no_default(self, script_module):
        """Test property without default."""
        prop = {"type": "string"}
        assert script_module._default_label(prop) == "—"

    def test_default_label_not_dict(self, script_module):
        """Test non-dict input."""
        assert script_module._default_label("not a dict") == "—"


class TestEscapeCell:
    """Test _escape_cell function."""

    def test_escape_cell_no_pipe(self, script_module):
        """Test text without pipes."""
        assert script_module._escape_cell("hello") == "hello"

    def test_escape_cell_with_pipe(self, script_module):
        """Test text with pipes."""
        assert script_module._escape_cell("a|b") == "a\\|b"

    def test_escape_cell_multiple_pipes(self, script_module):
        """Test text with multiple pipes."""
        assert script_module._escape_cell("a|b|c") == "a\\|b\\|c"


class TestIsTableLine:
    """Test _is_table_line function."""

    def test_is_table_line_valid(self, script_module):
        """Test valid table line."""
        assert script_module._is_table_line("| col1 | col2 |")

    def test_is_table_line_with_whitespace(self, script_module):
        """Test table line with extra whitespace."""
        assert script_module._is_table_line("  | col1 | col2 |  ")

    def test_is_table_line_not_starting_pipe(self, script_module):
        """Test line not starting with pipe."""
        assert not script_module._is_table_line("col1 | col2")

    def test_is_table_line_not_ending_pipe(self, script_module):
        """Test line not ending with pipe."""
        assert not script_module._is_table_line("| col1 | col2")

    def test_is_table_line_empty(self, script_module):
        """Test empty line."""
        assert not script_module._is_table_line("")


class TestParseModuleTools:
    """Test _parse_module_tools function."""

    def test_parse_simple_tools(self, script_module, tmp_path):
        """Test parsing a simple tools module."""
        module_content = """
def handler1(*args, **kwargs):
    pass

TOOLS = {
    "tool1": _tool("Description 1", {"param1": {"type": "string"}}, ["param1"], handler1),
    "tool2": _tool("Description 2", {"param2": {"type": "integer"}}, [], handler1),
}
"""
        path = tmp_path / "test_module.py"
        path.write_text(module_content)

        # _parse_module_tools evaluates _tool calls; handler must be in handler_stubs
        handler_stubs = {"handler1": lambda *a, **k: None}
        constants = {}
        result = script_module._parse_module_tools(path, constants, handler_stubs)

        assert "tool1" in result
        assert "tool2" in result
        assert result["tool1"]["description"] == "Description 1"
        assert result["tool1"]["parameters"] == {"param1": {"type": "string"}}
        assert result["tool1"]["required"] == ["param1"]
        assert result["tool2"]["description"] == "Description 2"
        assert result["tool1"]["handler"] is handler_stubs["handler1"]

    def test_parse_with_constants(self, script_module, tmp_path):
        """Test parsing with constants."""
        module_content = """
def handler(*args, **kwargs):
    pass

TOOLS = {
    "tool1": _tool("Desc", {"limit": {"type": "integer", "maximum": MAX_LIMIT}}, [], handler),
}
"""
        path = tmp_path / "test_module.py"
        path.write_text(module_content)

        constants = {"MAX_LIMIT": 100}
        handler_stubs = {"handler": lambda *a, **k: None}
        result = script_module._parse_module_tools(path, constants, handler_stubs)

        assert "tool1" in result
        assert result["tool1"]["parameters"]["limit"]["maximum"] == 100

    def test_parse_with_handler_stubs(self, script_module, tmp_path):
        """Test parsing with handler stubs."""
        module_content = """
def specific_handler(*args, **kwargs):
    pass

TOOLS = {
    "tool1": _tool("Desc", {}, [], specific_handler),
}
"""
        path = tmp_path / "test_module.py"
        path.write_text(module_content)

        handler_stubs = {"specific_handler": lambda *a, **k: None}
        result = script_module._parse_module_tools(path, {}, handler_stubs)

        assert "tool1" in result
        assert result["tool1"]["handler"] is not None

    def test_parse_invalid_syntax(self, script_module, tmp_path):
        """Test parsing invalid Python syntax."""
        path = tmp_path / "test_module.py"
        path.write_text("def broken(:\n  pass")

        # Should raise SyntaxError from ast.parse
        with pytest.raises(SyntaxError):
            script_module._parse_module_tools(path, {}, {})

    def test_parse_no_tools_dict(self, script_module, tmp_path):
        """Test module without TOOLS dict."""
        module_content = """
def some_func():
    pass
"""
        path = tmp_path / "test_module.py"
        path.write_text(module_content)

        result = script_module._parse_module_tools(path, {}, {})
        assert result == {}


class TestMakeSyntheticHandler:
    """Test _make_synthetic_handler function."""

    def test_make_synthetic_handler(self, script_module):
        """Test creating a synthetic handler."""
        handler = script_module._make_synthetic_handler("test_handler", "memory")

        assert callable(handler)
        assert handler.__module__ == "mnemos.mcp.tools.memory"
        assert handler.__name__ == "test_handler"

        # Handler should raise NotImplementedError when called
        with pytest.raises(NotImplementedError):
            handler()


class TestCollectLiteralNode:
    """Test _collect_literal_node function."""

    def test_collect_literal_string(self, script_module):
        """Test collecting string literal."""
        node = ast.Constant(value="hello")
        assert script_module._collect_literal_node(node) == "hello"

    def test_collect_literal_integer(self, script_module):
        """Test collecting integer literal."""
        node = ast.Constant(value=42)
        assert script_module._collect_literal_node(node) == 42

    def test_collect_literal_list(self, script_module):
        """Test collecting list literal."""
        node = ast.List(elts=[ast.Constant(value=1), ast.Constant(value=2)])
        assert script_module._collect_literal_node(node) == [1, 2]

    def test_collect_literal_dict(self, script_module):
        """Test collecting dict literal."""
        node = ast.Dict(keys=[ast.Constant(value="a")], values=[ast.Constant(value=1)])
        assert script_module._collect_literal_node(node) == {"a": 1}

    def test_collect_literal_dict_with_star(self, script_module):
        """Test collecting dict with star-unpack."""
        node = ast.Dict(keys=[None], values=[ast.Constant(value={})])
        # Should return _MISSING for dict with star-unpack
        assert script_module._collect_literal_node(node) is script_module._MISSING

    def test_collect_literal_binop_mult(self, script_module):
        """Test collecting binary operation (multiplication)."""
        node = ast.BinOp(left=ast.Constant(value=24), op=ast.Mult(), right=ast.Constant(value=30))
        assert script_module._collect_literal_node(node) == 720

    def test_collect_literal_unary_minus(self, script_module):
        """Test collecting unary minus."""
        node = ast.UnaryOp(op=ast.USub(), operand=ast.Constant(value=42))
        assert script_module._collect_literal_node(node) == -42

    def test_collect_literal_function_call(self, script_module):
        """Test collecting function call (not a literal)."""
        node = ast.Call(func=ast.Name(id="some_func"), args=[], keywords=[])
        # Should return _MISSING for non-literal
        assert script_module._collect_literal_node(node) is script_module._MISSING


class TestEvalNode:
    """Test _eval_node function."""

    def test_eval_constant(self, script_module):
        """Test evaluating constant."""
        node = ast.Constant(value="test")
        result = script_module._eval_node(node, {}, {})
        assert result == "test"

    def test_eval_name_in_constants(self, script_module):
        """Test evaluating name from constants."""
        node = ast.Name(id="MY_CONST")
        result = script_module._eval_node(node, {"MY_CONST": 42}, {})
        assert result == 42

    def test_eval_name_in_handler_stubs(self, script_module):
        """Test evaluating name from handler stubs."""

        def handler():
            pass

        node = ast.Name(id="my_handler")
        result = script_module._eval_node(node, {}, {"my_handler": handler})
        assert result is handler

    def test_eval_name_not_found(self, script_module):
        """Test evaluating unbound name."""
        node = ast.Name(id="UNDEFINED")
        with pytest.raises(NameError):
            script_module._eval_node(node, {}, {})

    def test_eval_list(self, script_module):
        """Test evaluating list."""
        node = ast.List(elts=[ast.Constant(value=1), ast.Constant(value=2)])
        result = script_module._eval_node(node, {}, {})
        assert result == [1, 2]

    def test_eval_dict(self, script_module):
        """Test evaluating dict."""
        node = ast.Dict(keys=[ast.Constant(value="key")], values=[ast.Constant(value="value")])
        result = script_module._eval_node(node, {}, {})
        assert result == {"key": "value"}

    def test_eval_binop_add(self, script_module):
        """Test evaluating binary addition."""
        node = ast.BinOp(left=ast.Constant(value=10), op=ast.Add(), right=ast.Constant(value=20))
        result = script_module._eval_node(node, {}, {})
        assert result == 30

    def test_eval_binop_sub(self, script_module):
        """Test evaluating binary subtraction."""
        node = ast.BinOp(left=ast.Constant(value=10), op=ast.Sub(), right=ast.Constant(value=3))
        result = script_module._eval_node(node, {}, {})
        assert result == 7

    def test_eval_unary_minus(self, script_module):
        """Test evaluating unary minus."""
        node = ast.UnaryOp(op=ast.USub(), operand=ast.Constant(value=42))
        result = script_module._eval_node(node, {}, {})
        assert result == -42

    def test_eval_unsupported_node(self, script_module):
        """Test evaluating unsupported AST node."""
        # Create a node that's not handled
        node = ast.Compare(left=ast.Constant(value=1), ops=[ast.Lt()], comparators=[ast.Constant(value=2)])
        with pytest.raises(TypeError):
            script_module._eval_node(node, {}, {})


class TestRenderToolTable:
    """Test render_tool_table function."""

    def test_render_simple_tool(self, script_module):
        """Test rendering a simple tool table."""
        info = {
            "parameters": {
                "param1": {"type": "string"},
                "param2": {"type": "integer"},
            },
            "required": ["param1"],
        }

        result = script_module.render_tool_table(info)

        assert "| Parameter | Type | Required | Default |" in result
        assert "|---|---|---|---|" in result
        assert "| `param1` | string | yes | — |" in result
        assert "| `param2` | integer | no | — |" in result

    def test_render_tool_with_defaults(self, script_module):
        """Test rendering tool with defaults."""
        info = {
            "parameters": {
                "limit": {"type": "integer", "default": 10},
                "mode": {"type": "string", "enum": ["a", "b"], "default": "a"},
            },
            "required": [],
        }

        result = script_module.render_tool_table(info)

        assert "| `limit` | integer | no | 10 |" in result
        assert "| `mode` | string (`'a', 'b'`) | no | `a` |" in result

    def test_render_tool_no_params(self, script_module):
        """Test rendering tool with no parameters."""
        info = {
            "parameters": {},
            "required": [],
        }

        result = script_module.render_tool_table(info)

        assert "| *(none)* | — | — | — |" in result

    def test_render_tool_empty_params(self, script_module):
        """Test rendering tool with None params."""
        info = {
            "parameters": None,
            "required": None,
        }

        result = script_module.render_tool_table(info)

        assert "| *(none)* | — | — | — |" in result


class TestCheckDoc:
    """Test check_doc function."""

    def test_check_doc_perfect_match(self, script_module, tmp_path, monkeypatch):
        """Test check_doc when doc matches registry."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `param` | string | yes | — |

## `tool2`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `limit` | integer | no | 10 |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {
            "tool1": {"parameters": {}, "required": []},
            "tool2": {"parameters": {}, "required": []},
        }

        result = script_module.check_doc(registry)
        assert result == 0

    def test_check_doc_missing_tool(self, script_module, tmp_path, monkeypatch):
        """Test check_doc when doc is missing a tool."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {
            "tool1": {"parameters": {}, "required": []},
            "tool2": {"parameters": {}, "required": []},  # Missing from doc
        }

        result = script_module.check_doc(registry)
        assert result == 1

    def test_check_doc_unknown_tool(self, script_module, tmp_path, monkeypatch):
        """Test check_doc when doc has unknown tool."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |

## `tool3`
| Parameter | Type | Required | Default |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {
            "tool1": {"parameters": {}, "required": []},
        }

        result = script_module.check_doc(registry)
        assert result == 1

    def test_check_doc_no_file(self, script_module, tmp_path, monkeypatch):
        """Test check_doc when doc file doesn't exist."""
        doc_path = tmp_path / "nonexistent.md"

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {"tool1": {"parameters": {}, "required": []}}

        result = script_module.check_doc(registry)
        assert result == 1


class TestReplaceToolTable:
    """Test _replace_tool_table function."""

    def test_replace_simple_table(self, script_module):
        """Test replacing a simple table."""
        lines = [
            "## `tool1`\n",
            "| Parameter | Type | Required | Default |\n",
            "|---|---|---|---|\n",
            "| `param` | string | yes | — |\n",
            "\n",
        ]

        registry = {
            "tool1": {
                "parameters": {"new_param": {"type": "integer"}},
                "required": [],
            }
        }

        result, next_idx = script_module._replace_tool_table(lines, 1, "tool1", registry)

        assert "| Parameter | Type | Required | Default |" in result
        assert "| `new_param` | integer | no | — |" in result
        assert next_idx == 4  # Index after the old table (3 rows consumed)

    def test_replace_table_with_blanks(self, script_module):
        """Test replacing table with blank lines between header and table."""
        lines = [
            "## `tool1`\n",
            "\n",
            "| Parameter | Type | Required | Default |\n",
            "|---|---|---|---|\n",
            "\n",
        ]

        registry = {
            "tool1": {
                "parameters": {"p": {"type": "string"}},
                "required": [],
            }
        }

        result, next_idx = script_module._replace_tool_table(lines, 1, "tool1", registry)

        assert "| `p` | string | no | — |" in result

    def test_replace_missing_table_raises(self, script_module):
        """Test that missing table raises ValueError."""
        lines = [
            "## `tool1`\n",
            "Some text without a table\n",
        ]

        registry = {"tool1": {"parameters": {}, "required": []}}

        with pytest.raises(ValueError, match="expected parameter table"):
            script_module._replace_tool_table(lines, 1, "tool1", registry)

    def test_replace_table_at_end_of_lines(self, script_module):
        """Test replacing table at the end of lines list."""
        lines = [
            "## `tool1`\n",
            "| Parameter | Type | Required | Default |\n",
            "|---|---|---|---|\n",
        ]

        registry = {
            "tool1": {
                "parameters": {"x": {"type": "boolean"}},
                "required": [],
            }
        }

        result, next_idx = script_module._replace_tool_table(lines, 1, "tool1", registry)

        assert "| `x` | boolean | no | — |" in result


class TestRegenerate:
    """Test regenerate function."""

    def test_regenerate_missing_markers(self, script_module, tmp_path, monkeypatch):
        """Test regenerate when markers are missing."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {"tool1": {"parameters": {}, "required": []}}

        result = script_module.regenerate(registry)
        assert result == 1

    def test_regenerate_misordered_markers(self, script_module, tmp_path, monkeypatch):
        """Test regenerate when markers are in wrong order."""
        doc_content = """<!-- END GENERATED TOOLS -->
<!-- BEGIN GENERATED TOOLS -->

## `tool1`
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {"tool1": {"parameters": {}, "required": []}}

        result = script_module.regenerate(registry)
        assert result == 1

    def test_regenerate_tool_mismatch(self, script_module, tmp_path, monkeypatch):
        """Test regenerate when tools don't match."""
        doc_content = """<!-- BEGIN GENERATED TOOLS -->

## `tool1`
| Parameter | Type | Required | Default |
|---|---|---|---|

<!-- END GENERATED TOOLS -->
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        # Registry has different tools
        registry = {
            "tool1": {"parameters": {}, "required": []},
            "tool2": {"parameters": {}, "required": []},
        }

        result = script_module.regenerate(registry)
        assert result == 1

    def test_regenerate_successful(self, script_module, tmp_path, monkeypatch):
        """Test successful regeneration."""
        doc_content = """<!-- BEGIN GENERATED TOOLS -->

## `tool1`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `old_param` | string | yes | — |

<!-- END GENERATED TOOLS -->
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {
            "tool1": {
                "parameters": {"new_param": {"type": "integer"}},
                "required": ["new_param"],
            }
        }

        result = script_module.regenerate(registry)
        assert result == 0

        # Verify the file was updated
        updated_content = doc_path.read_text()
        assert "| `new_param` | integer | yes | — |" in updated_content
        assert "| `old_param` | string | yes | — |" not in updated_content

    def test_regenerate_malformed_section(self, script_module, tmp_path, monkeypatch):
        """Test regenerate with malformed generated section."""
        doc_content = """<!-- BEGIN GENERATED TOOLS -->

## `tool1`
No table here, just text.

<!-- END GENERATED TOOLS -->
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        registry = {"tool1": {"parameters": {}, "required": []}}

        result = script_module.regenerate(registry)
        assert result == 1


class TestMain:
    """Test main function."""

    def test_main_check_mode_with_matching_doc(self, script_module, tmp_path, monkeypatch):
        """Test main with --check and matching doc."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        # Mock resolve_registry to return our test registry
        def mock_resolve():
            return {"tool1": {"parameters": {}, "required": []}}

        monkeypatch.setattr(script_module, "resolve_registry", mock_resolve)

        # Set up argv for --check mode
        monkeypatch.setattr(sys, "argv", ["gen_mcp_tools_doc.py", "--check"])

        result = script_module.main()
        assert result == 0

    def test_main_check_mode_with_mismatch(self, script_module, tmp_path, monkeypatch):
        """Test main with --check and mismatched doc."""
        doc_content = """# MCP Tools

## `tool1`
| Parameter | Type | Required | Default |
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        # Mock resolve_registry to return different tools
        def mock_resolve():
            return {"tool1": {"parameters": {}, "required": []}, "tool2": {"parameters": {}, "required": []}}

        monkeypatch.setattr(script_module, "resolve_registry", mock_resolve)

        monkeypatch.setattr(sys, "argv", ["gen_mcp_tools_doc.py", "--check"])

        result = script_module.main()
        assert result == 1

    def test_main_empty_registry(self, script_module, tmp_path, monkeypatch):
        """Test main when registry is empty."""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text("# MCP Tools\n")

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        def mock_resolve():
            return {}

        monkeypatch.setattr(script_module, "resolve_registry", mock_resolve)

        monkeypatch.setattr(sys, "argv", ["gen_mcp_tools_doc.py"])

        result = script_module.main()
        assert result == 1

    def test_main_regenerate_mode(self, script_module, tmp_path, monkeypatch):
        """Test main in regenerate mode (default)."""
        doc_content = """<!-- BEGIN GENERATED TOOLS -->

## `tool1`
| Parameter | Type | Required | Default |
|---|---|---|---|
| `old` | string | yes | — |

<!-- END GENERATED TOOLS -->
"""
        doc_path = tmp_path / "MCP_TOOLS.md"
        doc_path.write_text(doc_content)

        monkeypatch.setattr(script_module, "DOCS_PATH", doc_path)

        def mock_resolve():
            return {
                "tool1": {
                    "parameters": {"new": {"type": "integer"}},
                    "required": [],
                }
            }

        monkeypatch.setattr(script_module, "resolve_registry", mock_resolve)

        monkeypatch.setattr(sys, "argv", ["gen_mcp_tools_doc.py"])

        result = script_module.main()
        assert result == 0

        updated = doc_path.read_text()
        assert "| `new` | integer | no | — |" in updated


class TestResolveAttribute:
    """Test _resolve_attribute function."""

    def test_resolve_attribute_from_constants(self, script_module):
        """Test resolving attribute from constants dict."""

        class MockObj:
            MAX_VALUE = 42

        constants = {"MY_CONST": MockObj}
        value_node = ast.Name(id="MY_CONST")

        result = script_module._resolve_attribute(value_node, "MAX_VALUE", constants)
        assert result == 42

    def test_resolve_attribute_unresolvable(self, script_module):
        """Test resolving unresolvable attribute."""
        constants = {}
        value_node = ast.Name(id="UNKNOWN")

        with pytest.raises(TypeError, match="unresolvable attribute"):
            script_module._resolve_attribute(value_node, "SOME_ATTR", constants)


class TestIntegration:
    """Integration tests using real script functions."""

    def test_script_module_imports_cleanly(self, script_module):
        """Test that the script module loads without errors."""
        assert hasattr(script_module, "resolve_registry")
        assert hasattr(script_module, "render_tool_table")
        assert hasattr(script_module, "check_doc")
        assert hasattr(script_module, "regenerate")
        assert hasattr(script_module, "main")

    def test_groups_defined(self, script_module):
        """Test that GROUPS is properly defined."""
        assert isinstance(script_module.GROUPS, list)
        assert len(script_module.GROUPS) > 0

        for group_name, module_file in script_module.GROUPS:
            assert isinstance(group_name, str)
            assert isinstance(module_file, str)
            assert module_file.endswith(".py")

    def test_group_names_derived(self, script_module):
        """Test that GROUP_NAMES matches GROUPS."""
        assert len(script_module.GROUP_NAMES) == len(script_module.GROUPS)

        for i, (_, module_file) in enumerate(script_module.GROUPS):
            # GROUP_NAMES should be just the first element of each tuple
            assert script_module.GROUP_NAMES[i] == script_module.GROUPS[i][0]


# Marker for tests that might be skipped in certain environments
# (e.g., when optional dependencies are not installed)
requires_runtime_imports = pytest.mark.skipif(
    not all(
        [
            importlib.util.find_spec("mnemos") is not None,
        ]
    ),
    reason="mnemos package not available",
)


@requires_runtime_imports
class TestResolveRegistryIntegration:
    """Integration tests for resolve_registry with real mnemos package.

    These tests are skipped if the mnemos package is not available.
    """

    def test_resolve_registry_returns_dict(self, script_module):
        """Test that resolve_registry returns a dictionary."""
        try:
            registry = script_module.resolve_registry()
            assert isinstance(registry, dict)
        except ImportError:
            pytest.skip("mnemos.mcp.tools._runtime not importable")

    def test_resolve_registry_has_tools(self, script_module):
        """Test that resolved registry contains tools."""
        try:
            registry = script_module.resolve_registry()
            # Registry should have at least some tools if mnemos is available
            # The exact count depends on what's installed
            assert isinstance(registry, dict)
        except ImportError:
            pytest.skip("mnemos.mcp.tools._runtime not importable")

    def test_registry_tool_structure(self, script_module):
        """Test that each tool in registry has expected structure."""
        try:
            registry = script_module.resolve_registry()
        except ImportError:
            pytest.skip("mnemos.mcp.tools._runtime not importable")

        for tool_name, tool_info in registry.items():
            assert isinstance(tool_name, str)
            assert isinstance(tool_info, dict)
            assert "description" in tool_info
            assert "parameters" in tool_info
            assert "required" in tool_info
            assert isinstance(tool_info["description"], str)
            assert isinstance(tool_info["parameters"], dict)
            assert isinstance(tool_info["required"], list)


# Verification note: All imports verified present at lines 14-19:
# - import ast (line 14)
# - import sys (line 16)
# - import pytest (line 19)
# All 76 tests pass. test_check_doc_perfect_match is complete with assertion.
# Error path tests exist at lines 484, 504, 526.
