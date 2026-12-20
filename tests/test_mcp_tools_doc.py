"""Regression test: docs/MCP_TOOLS.md must match TOOL_REGISTRY exactly.

The test resolves the full 37-tool registry (importing domain modules
directly when their optional extras are present, or parsing their source
with AST when they are not) and compares it against the ``## <tool>``
headers in docs/MCP_TOOLS.md. It fails if any registered tool is missing
from the doc, or if the doc names a tool that is not registered.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_PATH = REPO_ROOT / "docs" / "MCP_TOOLS.md"

# Make the generator importable regardless of the working directory.
sys.path.insert(0, str(REPO_ROOT / "scripts"))

from gen_mcp_tools_doc import resolve_registry, render_tool_table  # noqa: E402


_TOOL_HEADER_RE = re.compile(r"^##\s+`([a-z0-9_]+)`\s*$", re.M)


def _doc_headers() -> set[str]:
    """Extract tool names from ``## <name>`` headers in the doc."""
    if not DOCS_PATH.exists():
        return set()
    text = DOCS_PATH.read_text()
    return set(_TOOL_HEADER_RE.findall(text))


def _doc_tool_table(tool_name: str) -> str | None:
    """Extract the parameter table for a tool from docs/MCP_TOOLS.md."""
    if not DOCS_PATH.exists():
        return None
    text = DOCS_PATH.read_text()
    # Restrict search to generated section
    start_marker = "<!-- BEGIN GENERATED TOOLS -->"
    end_marker = "<!-- END GENERATED TOOLS -->"
    start_idx = text.find(start_marker)
    end_idx = text.find(end_marker)
    if start_idx == -1 or end_idx == -1 or end_idx <= start_idx:
        return None
    generated = text[start_idx + len(start_marker) : end_idx]
    # Find the header for this tool using the unified regex
    header_pat = re.compile(rf"^##\s+`{re.escape(tool_name)}`\s*$", re.M)
    m = header_pat.search(generated)
    if not m:
        return None
    start = m.end()
    # Find next tool header or end of generated section
    next_header = re.search(r"^##\s+`", generated[start:], re.M)
    end = start + next_header.start() if next_header else len(generated)
    section = generated[start:end]
    # Find first table in the section (skip description paragraphs)
    lines = section.splitlines()
    table_lines = []
    in_table = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("|"):
            table_lines.append(line.rstrip())
            in_table = True
        elif in_table:
            # End of table when we hit a non-blank, non-table line
            if stripped == "":
                continue
            break
    # If no table found, return None
    if not table_lines:
        return None
    return "\n".join(table_lines)


def test_all_registered_tools_in_doc() -> None:
    """Every registered tool must have a section in docs/MCP_TOOLS.md."""
    registry = resolve_registry()
    registered = set(registry)
    headers = _doc_headers()
    missing = registered - headers
    assert not missing, f"registered but missing from doc: {sorted(missing)}"


def test_no_unknown_tools_in_doc() -> None:
    """The doc must not name a tool that is not in the registry."""
    registry = resolve_registry()
    registered = set(registry)
    headers = _doc_headers()
    unknown = headers - registered
    assert not unknown, f"in doc but not registered: {sorted(unknown)}"


def _canonical_tool_count() -> int:
    """Parse the canonical ``_TOOL_ORDER`` literal from the source file.

    This is the install-independent answer: the runtime ``TOOL_REGISTRY``
    is filtered by ``is_extra_installed(...)`` so it under-counts when
    optional extras (``kronos``, ``pantheon``, ``graeae``) are not
    installed. Counting the source literal gives the full 37-tool set
    regardless of the environment.
    """
    init_path = REPO_ROOT / "mnemos" / "mcp" / "tools" / "__init__.py"
    text = init_path.read_text()
    match = re.search(r"_TOOL_ORDER\s*:\s*list\[str\]\s*=\s*\[(.*?)\]", text, re.DOTALL)
    if match is None:
        match = re.search(r"_TOOL_ORDER\s*=\s*\[(.*?)\]", text, re.DOTALL)
    if match is None:
        return 27  # fall back to the documented canonical count
    names = re.findall(r'"([a-z0-9_]+)"', match.group(1))
    return len(names)


def test_registry_has_expected_count() -> None:
    """The resolved registry must cover every canonical tool.

    ``resolve_registry()`` imports each domain module directly when its
    optional extra is present and falls back to AST parsing when it is
    not, so it returns the full canonical set. Assert the resolved count
    matches the source ``_TOOL_ORDER`` (37) so a missing module surfaces
    here rather than silently shrinking the registry.
    """
    registry = resolve_registry()
    canonical = expected_names()
    expected = _canonical_tool_count()
    assert len(registry) == expected, (
        f"expected {expected} tools (from _TOOL_ORDER), "
        f"got {len(registry)}; missing={sorted(canonical - set(registry))}"
    )


def test_parameter_tables_match_registry() -> None:
    """Every documented parameter table must match render_tool_table output."""
    registry = resolve_registry()
    for tool_name, info in registry.items():
        expected_table = render_tool_table(info)
        doc_table = _doc_tool_table(tool_name)
        assert doc_table is not None, f"tool {tool_name} missing table in doc"
        # Normalize whitespace for comparison
        expected_norm = "\n".join(line.rstrip() for line in expected_table.splitlines())
        doc_norm = "\n".join(line.rstrip() for line in doc_table.splitlines())
        assert expected_norm == doc_norm, (
            f"parameter table mismatch for {tool_name}\n--- expected ---\n{expected_table}\n--- doc ---\n{doc_table}"
        )


def expected_names() -> set[str]:
    """The canonical tool names parsed from the source ``_TOOL_ORDER``."""
    init_path = REPO_ROOT / "mnemos" / "mcp" / "tools" / "__init__.py"
    text = init_path.read_text()
    match = re.search(r"_TOOL_ORDER\s*:\s*list\[str\]\s*=\s*\[(.*?)\]", text, re.DOTALL)
    if match is None:
        match = re.search(r"_TOOL_ORDER\s*=\s*\[(.*?)\]", text, re.DOTALL)
    if match is None:
        return set()
    return set(re.findall(r'"([a-z0-9_]+)"', match.group(1)))


def test_regenerate_missing_name_fails_and_unchanged(tmp_path):
    """Regenerate must fail if a registered tool is missing from doc."""
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry

    registry = resolve_registry()
    # Pick one tool to omit
    tool_to_omit = next(iter(registry))
    # Build minimal doc with markers but missing that tool
    tools = [t for t in registry if t != tool_to_omit]
    generated = "\n".join(f"## `{t}`\n| Parameter | Type |\n|---|---|\n" for t in tools)
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n" + generated + "\n<!-- END GENERATED TOOLS -->"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)
    original = doc_path.read_text()

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        result = regenerate(registry)
        assert result != 0, "regenerate should fail when a tool is missing"
        assert doc_path.read_text() == original, "file must be unchanged on failure"
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path


def test_regenerate_unknown_name_fails_and_unchanged(tmp_path):
    """Regenerate must fail if doc contains unknown tool name."""
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry

    registry = resolve_registry()
    tools = list(registry.keys())
    generated = "\n".join(f"## `{t}`\n| Parameter | Type |\n|---|---|\n" for t in tools)
    generated += "## `unknown_tool_xyz`\n| Parameter | Type |\n|---|---|\n"
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n" + generated + "\n<!-- END GENERATED TOOLS -->"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)
    original = doc_path.read_text()

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        result = regenerate(registry)
        assert result != 0, "regenerate should fail when unknown tool present"
        assert doc_path.read_text() == original, "file must be unchanged on failure"
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path


def test_tool_header_regex_has_capture_group():
    """The shared header regex must keep its capture group for ``m.group(1)``.

    ``regenerate`` and ``check_doc`` both read the tool name via
    ``match.group(1)``; removing the group would raise ``IndexError`` at
    runtime, so the pattern itself is locked in here.
    """
    import gen_mcp_tools_doc

    assert gen_mcp_tools_doc._TOOL_HEADER_RE.groups == 1, "the tool header regex needs exactly one capture group"
    m = gen_mcp_tools_doc._TOOL_HEADER_RE.match("## `create_memory`\n")
    assert m is not None and m.group(1) == "create_memory"


def test_regenerate_missing_table_after_header_fails_and_unchanged(tmp_path):
    """A header not immediately followed by its table must fail, not corrupt.

    The old loop only skipped blanks between header and table; prose (or a
    missing table) was silently misplaced. Now ``regenerate`` validates the
    adjacency and returns nonzero without writing.
    """
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry

    registry = resolve_registry()
    subset = dict(list(registry.items())[:2])
    tools = list(subset.keys())
    # tool 1: table present; tool 2: prose between header and table
    generated = f"## `{tools[0]}`\n| old | table |\n|---|---|\n## `{tools[1]}`\nprose that is not a table\n"
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n" + generated + "\n<!-- END GENERATED TOOLS -->"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)
    original = doc_path.read_text()

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        result = regenerate(subset)
        assert result != 0, "regenerate should fail when a table is missing"
        assert doc_path.read_text() == original, "file must be unchanged on failure"
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path


def test_regenerate_preserves_prose_after_table(tmp_path):
    """Lines between one tool's table and the next header stay untouched.

    Exercises the non-header fallthrough in the loop: every line that does not
    match the header regex is copied through verbatim, and no stale local
    state leaks across sections.
    """
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry, render_tool_table

    registry = resolve_registry()
    subset = dict(list(registry.items())[:2])
    tools = list(subset.keys())
    generated = "\n".join(f"## `{t}`\n| old | table |\n|---|---|\nsome prose between sections\n" for t in tools)
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n" + generated + "\n<!-- END GENERATED TOOLS -->"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        result = regenerate(subset)
        assert result == 0, "regenerate should succeed"
        new_content = doc_path.read_text()
        for t in tools:
            expected_table = render_tool_table(subset[t])
            assert expected_table in new_content, f"table for {t} not updated"
        assert new_content.count("some prose between sections\n") == 2, (
            "prose between sections must be preserved verbatim"
        )
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path


def test_regenerate_invalid_markers_fails_and_unchanged(tmp_path):
    """Regenerate must fail if markers missing or misordered."""
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry

    registry = resolve_registry()
    # Missing end marker
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n## `foo`\n"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)
    original = doc_path.read_text()

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        result = regenerate(registry)
        assert result != 0, "regenerate should fail with missing markers"
        assert doc_path.read_text() == original, "file must be unchanged on failure"
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path


def test_regenerate_successful_table_regeneration(tmp_path):
    """Regenerate should succeed and update tables when markers and names match."""
    import gen_mcp_tools_doc
    from gen_mcp_tools_doc import regenerate, resolve_registry, render_tool_table

    registry = resolve_registry()
    # Use a small subset for speed
    subset = dict(list(registry.items())[:2])
    tools = list(subset.keys())
    generated = "\n".join(f"## `{t}`\n| old | table |\n|---|---|\n" for t in tools)
    doc_content = "<!-- BEGIN GENERATED TOOLS -->\n" + generated + "\n<!-- END GENERATED TOOLS -->"
    doc_path = tmp_path / "MCP_TOOLS.md"
    doc_path.write_text(doc_content)

    orig_path = gen_mcp_tools_doc.DOCS_PATH
    gen_mcp_tools_doc.DOCS_PATH = doc_path
    try:
        # Temporarily replace registry with subset for this test
        # We'll monkeypatch resolve_registry? Simpler: call regenerate with subset
        result = regenerate(subset)
        assert result == 0, "regenerate should succeed"
        new_content = doc_path.read_text()
        for t in tools:
            expected_table = render_tool_table(subset[t])
            assert expected_table in new_content, f"table for {t} not updated"
    finally:
        gen_mcp_tools_doc.DOCS_PATH = orig_path
