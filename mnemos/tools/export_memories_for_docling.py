"""Export MNEMOS memories in Docling-compatible formats (Markdown, HTML, Plain Text).

This is a library of formatters. To fetch memories from a running server,
set the following environment variables and use your own HTTP client:

    MNEMOS_BASE      — API base URL (e.g. http://localhost:5002)
    MNEMOS_API_KEY   — Bearer token for authentication

Nothing in this module makes network calls or carries a default host/key —
bring your own.
"""

from datetime import datetime
from html import escape as _html_escape
from pathlib import Path
from typing import List, Dict, Any


def _esc(value: Any) -> str:
    """HTML-escape a dynamic field for safe insertion into the export.

    All values inserted into the HTML output must go through this helper
    so a stored <script> tag or event-handler payload cannot execute
    when the exported document is opened. Non-string values are coerced
    via str() first; ``None`` and missing values are passed through so
    the caller can supply a fallback label.
    """
    if value is None:
        return ""
    return _html_escape(str(value), quote=True)


def _readable(memories: List[Dict[str, Any]]):
    """Each memory with its archived text as the body; these files keep no archive state."""
    from mnemos.domain.portability.archives import concept_only_row
    from mnemos.core.secret_detection import is_vault_designated
    from mnemos.portability.charon import _redact_row, _redact_vault_row

    for memory in memories:
        if is_vault_designated(memory):
            yield _redact_vault_row(memory)
            continue
        row = _redact_row(memory)
        yield concept_only_row(row) or {**row, "content": "(archived; the export does not hold its text)"}


def export_memories_markdown(memories: List[Dict[str, Any]], output_file: Path) -> None:
    """Export memories as a single Markdown document (Docling-compatible)."""
    with open(output_file, "w") as f:
        f.write("# MNEMOS Memory Export\n\n")
        f.write(f"Exported: {datetime.now().isoformat()}\n")
        f.write(f"Total memories: {len(memories)}\n\n")
        f.write("---\n\n")

        for mem in _readable(memories):
            f.write(f"## {mem.get('id', 'Unknown')}\n\n")
            f.write(f"**Category:** {mem.get('category', 'N/A')}\n\n")
            if mem.get("subcategory"):
                f.write(f"**Subcategory:** {mem.get('subcategory')}\n\n")
            f.write(f"**Created:** {mem.get('created', 'N/A')}\n\n")
            f.write("### Content\n\n")
            f.write(mem.get("content", "(empty)"))
            f.write("\n\n---\n\n")


def export_memories_plaintext(memories: List[Dict[str, Any]], output_file: Path) -> None:
    """Export memories as plain text (Docling-compatible)."""
    with open(output_file, "w") as f:
        f.write("MNEMOS MEMORY EXPORT\n")
        f.write("=" * 80 + "\n\n")
        f.write(f"Exported: {datetime.now().isoformat()}\n")
        f.write(f"Total memories: {len(memories)}\n\n")
        f.write("=" * 80 + "\n\n")

        for mem in _readable(memories):
            f.write(f"ID: {mem.get('id', 'Unknown')}\n")
            f.write(f"Category: {mem.get('category', 'N/A')}\n")
            if mem.get("subcategory"):
                f.write(f"Subcategory: {mem.get('subcategory')}\n")
            f.write(f"Created: {mem.get('created', 'N/A')}\n")
            f.write("\n" + "-" * 80 + "\n\n")
            f.write(mem.get("content", "(empty)"))
            f.write("\n\n" + "=" * 80 + "\n\n")


def export_memories_html(memories: List[Dict[str, Any]], output_file: Path) -> None:
    """Export memories as HTML (Docling-compatible)."""
    with open(output_file, "w") as f:
        f.write("<!DOCTYPE html>\n")
        f.write("<html>\n<head>\n")
        f.write("<meta charset='UTF-8'>\n")
        f.write("<title>MNEMOS Memory Export</title>\n")
        f.write("<style>\n")
        f.write("body { font-family: Arial, sans-serif; line-height: 1.6; margin: 20px; }\n")
        f.write(".memory { border: 1px solid #ddd; padding: 15px; margin: 20px 0; }\n")
        f.write(".memory-id { font-weight: bold; color: #333; }\n")
        f.write(".memory-meta { color: #666; font-size: 0.9em; margin: 10px 0; }\n")
        f.write(".memory-content { white-space: pre-wrap; background: #f5f5f5; padding: 10px; }\n")
        f.write("</style>\n")
        f.write("</head>\n<body>\n")
        f.write("<h1>MNEMOS Memory Export</h1>\n")
        f.write(f"<p>Exported: {_esc(datetime.now().isoformat())}</p>\n")
        f.write(f"<p>Total memories: {len(memories)}</p>\n")

        for mem in _readable(memories):
            f.write("<div class='memory'>\n")
            f.write(f"<div class='memory-id'>{_esc(mem.get('id', 'Unknown'))}</div>\n")
            f.write("<div class='memory-meta'>\n")
            f.write(f"Category: {_esc(mem.get('category', 'N/A'))}<br/>\n")
            if mem.get("subcategory"):
                f.write(f"Subcategory: {_esc(mem.get('subcategory'))}<br/>\n")
            f.write(f"Created: {_esc(mem.get('created', 'N/A'))}\n")
            f.write("</div>\n")
            f.write("<div class='memory-content'>\n")
            # Wrap content in a <pre> so the white-space CSS rule applies
            # AFTER escaping, not before. Escape is mandatory even though
            # the wrapping is structural — a stored </pre> in user content
            # would otherwise escape the block.
            f.write("<pre>")
            f.write(_esc(mem.get("content", "(empty)")))
            f.write("</pre>\n")
            f.write("</div>\n")
            f.write("</div>\n")

        f.write("</body>\n</html>\n")


def print_usage():
    """Print usage instructions."""
    print("""
MNEMOS Memory Export for Docling
--------------------------------

This module provides formatters to render MNEMOS memories as Markdown, plain
text, or HTML suitable for ingestion by IBM Docling.

Usage (from Python):

  from mnemos.tools.export_memories_for_docling import (
      export_memories_markdown,
      export_memories_plaintext,
      export_memories_html,
  )

  memories = [...]  # fetched from your MNEMOS server
  export_memories_markdown(memories, Path('output.md'))
  export_memories_plaintext(memories, Path('output.txt'))
  export_memories_html(memories, Path('output.html'))

Supported Docling input formats:
  - Markdown (.md)
  - Plain Text (.txt)
  - HTML (.html)
  - PDF (.pdf) — if Docling has PDF support

Fetching memories from MNEMOS:

  export MNEMOS_BASE=http://localhost:5002
  export MNEMOS_API_KEY=<your-bearer-token>

  curl -X POST "$MNEMOS_BASE/v1/memories/search" \\
    -H "Authorization: Bearer $MNEMOS_API_KEY" \\
    -H 'Content-Type: application/json' \\
    -d '{"query":"*","limit":10000}'

Feed the JSON result into one of the formatters above.
""")


if __name__ == "__main__":
    print_usage()
