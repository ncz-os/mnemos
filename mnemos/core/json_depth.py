"""Nesting limits for JSON text read from storage and import files."""

from __future__ import annotations

import json
import re
from typing import Any


def exceeds_json_depth(text: str, limit: int) -> bool:
    """Count containers before decoding, ignoring brackets in JSON strings."""
    if text.count("[") + text.count("{") <= limit:
        return False
    depth = 0
    quoted = escaped = False
    for char in text:
        if escaped:
            escaped = False
        elif quoted and char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif not quoted:
            if char in "[{":
                depth += 1
                if depth > limit:
                    return True
            elif char in "]}":
                depth -= 1
                if depth < 0:
                    return True
    return False


def load_stored_json(text: str | bytes | bytearray) -> Any:
    """Read a stored JSON value with a fixed upper bound on decoder depth."""
    if isinstance(text, (bytes, bytearray)):
        text = text.decode(json.detect_encoding(text))
    if not isinstance(text, str):
        raise TypeError("Expected JSON text")
    if exceeds_json_depth(text, 100):
        raise ValueError("Stored JSON exceeds the nesting limit")
    try:
        return json.loads(text)
    except RecursionError as exc:
        raise ValueError("Stored JSON exceeds the decoder depth") from exc


def names_json_marker(text: str, marker: str) -> bool:
    """Recognize a marker even when unreadable JSON escapes letters in its name."""
    return marker in text or marker in re.sub(
        r"\\u([0-9a-fA-F]{4})", lambda match: chr(int(match[1], 16)), text
    )
