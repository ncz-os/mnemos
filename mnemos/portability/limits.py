"""Bounds on what an import reads, and strict JSON parsing.

A bundle or container is a file somebody hands over, so its size, record count
and nesting are checked before its content is built in memory. Every bound is
an environment setting; the defaults hold a store of a few hundred thousand
memories.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mnemos.core.config import import_limit_env
from mnemos.core.json_depth import exceeds_json_depth

_MIB = 1024 * 1024

MPF_SIDECARS = (
    "kg_triples", "relations", "memory_versions", "compression_manifest",
    "compression_candidates", "embeddings", "attestations", "deletion_log",
)

#: A JSON string (skipped whole), a bracket or a separator between entries.
_ENTRY_TOKENS = re.compile(r'"(?:[^"\\]|\\.)*+"|[\[\]{},]', re.DOTALL)


class ImportLimitError(ValueError):
    """An import file exceeds a configured bound."""


@dataclass(frozen=True)
class ImportLimits:
    """The bounds in force; see :func:`import_limits`."""

    #: One container or MPF file.
    file_bytes: int
    #: All files of one bundle together.
    total_bytes: int
    #: One record: a concept file, or one line of a sidecar.
    record_bytes: int
    #: Concepts in one bundle, and records in one container.
    records: int
    #: Rows in one sidecar.
    sidecar_rows: int
    #: Nesting of one JSON or YAML value.
    depth: int


def import_limits() -> ImportLimits:
    return ImportLimits(
        file_bytes=import_limit_env("MNEMOS_IMPORT_MAX_FILE_BYTES", 1024 * _MIB),
        total_bytes=import_limit_env("MNEMOS_IMPORT_MAX_TOTAL_BYTES", 16 * 1024 * _MIB),
        record_bytes=import_limit_env("MNEMOS_IMPORT_MAX_RECORD_BYTES", 64 * _MIB),
        records=import_limit_env("MNEMOS_IMPORT_MAX_RECORDS", 5_000_000),
        sidecar_rows=import_limit_env("MNEMOS_IMPORT_MAX_SIDECAR_ROWS", 10_000_000),
        depth=import_limit_env("MNEMOS_IMPORT_MAX_DEPTH", 100),
    )


def check_file_size(path: Path, limit: int, label: str) -> int:
    size = path.stat().st_size
    if size > limit:
        raise ImportLimitError(f"{label} is {size} bytes; the limit is {limit}")
    return size


def bounded_lines(path: Path, limit: int, label: str) -> Iterator[str]:
    """The non-empty lines of a JSONL file; a longer line is refused unread."""
    with path.open("rb") as handle:
        while True:
            raw = handle.readline(limit + 1)
            if not raw:
                return
            if len(raw) > limit:
                raise ImportLimitError(f"{label} has a row larger than {limit} bytes")
            line = raw.decode("utf-8").strip()
            if line:
                yield line


def _no_constant(name: str) -> Any:
    raise ValueError(f"not JSON: {name}")


def _finite(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"number out of range: {text[:40]}")
    return value


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out = dict(pairs)
    if len(out) != len(pairs):
        seen: set[str] = set()
        for key, _value in pairs:
            if key in seen:
                raise ValueError(f"duplicate key: {key[:80]!r}")
            seen.add(key)
    return out


def check_depth(text: str, limit: int, label: str) -> None:
    """Refuse JSON text nested deeper than ``limit``, before it is parsed."""
    if exceeds_json_depth(text, limit):
        raise ImportLimitError(f"{label} is nested deeper than {limit} levels")


def check_entries(text: str, *, label: str, outer_depth: int = 0) -> None:
    """Hold JSON collections to the record bounds before parsing them.

    An array that is not inside another array is a list of records or of rows:
    its entries are counted, and each is measured, without building any of them.
    The top-level array and memory wrappers take the record count. Each
    member of an MPF embeddings object is one row, including its key.
    """
    bounds = import_limits()
    # Nesting first: the scan below keeps one entry per open bracket.
    check_depth(text, bounds.depth - outer_depth, label)
    separators = text.count(",")
    if len(text.encode("utf-8", "surrogatepass")) <= bounds.record_bytes and separators < min(
        bounds.records, bounds.sidecar_rows
    ):
        return
    # One per open bracket: [counted collection, entries, start of this entry, limit].
    stack: list[list[Any]] = []
    inside_collection = False
    name = f'"{label}"' if outer_depth else ""
    for match in _ENTRY_TOKENS.finditer(text):
        token = match.group()
        if token[0] == '"':
            # An escaped spelling names the same member.
            name = token if "\\" not in token else _member_name(token)
            continue
        top = stack[-1] if stack else None
        if token == ",":
            if top is not None and top[0]:
                _check_entry(text, top[2], match.start(), bounds.record_bytes, label)
                top[1] += 1
                if top[1] > top[3]:
                    raise ImportLimitError(f"{label} holds an array of more than {top[3]} entries")
                top[2] = match.end()
        elif token in "[{":
            level = len(stack) + outer_depth
            mapping = token == "{" and level == 1 and name == '"embeddings"'
            counted = not inside_collection and (token == "[" or mapping)
            records = level == 0 or (level == 1 and name in ('"records"', '"memories"', '"concepts"', '"data"'))
            limit = bounds.records if records else bounds.sidecar_rows
            stack.append([counted, 1, match.end(), limit])
            inside_collection |= counted
        elif top is not None:
            if top[0]:
                _check_entry(text, top[2], match.start(), bounds.record_bytes, label)
                inside_collection = False
            stack.pop()


def _member_name(token: str) -> str:
    try:
        return f'"{json.loads(token)}"'
    except ValueError:
        return token


def _check_entry(text: str, start: int, end: int, limit: int, label: str) -> None:
    """Measure one entry in UTF-8 bytes; a character takes at most four."""
    if (end - start) * 4 > limit and len(text[start:end].encode("utf-8", "surrogatepass")) > limit:
        raise ImportLimitError(f"{label} has an entry larger than {limit} bytes")


def numbered_lines(
    path: Path, *, label: str, on_bad_line: Callable[[int, json.JSONDecodeError], None] | None = None
) -> Iterator[tuple[int, dict[str, Any]]]:
    """Yield numbered JSONL records and at most one final sidecar trailer.

    The independent-record importer may report stray lines and continue.
    Malformed objects, policy violations and limit errors stop every reader.
    """
    bounds = import_limits()
    check_file_size(path, bounds.file_bytes, label)
    records = 0
    trailer = False
    with path.open("rb") as handle:
        number = 0
        while True:
            raw = handle.readline(bounds.record_bytes + 1)
            if not raw:
                return
            number += 1
            if len(raw) > bounds.record_bytes:
                raise ImportLimitError(f"{label} line {number} is larger than {bounds.record_bytes} bytes")
            line = raw.decode("utf-8").strip()
            if not line:
                continue
            if trailer:
                raise ValueError(f"{label}: the sidecar trailer must be the last entry")
            location = f"{label} line {number}"
            check_entries(line, label=location)
            try:
                parsed = loads_strict(line, label=location)
            except json.JSONDecodeError as exc:
                # A malformed object could be a trailer carrying deletions.
                if on_bad_line is None or line.startswith("{"):
                    raise
                records += 1
                if records > bounds.records:
                    raise ImportLimitError(f"{label} holds more than {bounds.records} records") from exc
                on_bad_line(number, exc)
                continue
            if not isinstance(parsed, dict):
                raise ValueError(f"{location} must be a JSON object")
            trailer = "mpf_sidecars" in parsed
            if trailer:
                keys = parsed.keys() - {"mpf_sidecars"}
                if parsed["mpf_sidecars"] is not True or not keys or keys.difference(MPF_SIDECARS):
                    raise ValueError(f"{location}: expected a sidecar trailer")
                for key in keys:
                    rows = parsed[key]
                    if key == "embeddings" and isinstance(rows, dict):
                        continue
                    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
                        raise ValueError(f"{location}: expected {key} rows in the sidecar trailer")
            else:
                records += 1
                if records > bounds.records:
                    raise ImportLimitError(f"{label} holds more than {bounds.records} records")
            yield number, parsed


def read_bounded_text(path: Path, *, label: str) -> str:
    """The text of one JSON file that is within every import bound."""
    bounds = import_limits()
    check_file_size(path, bounds.file_bytes, label)
    text = path.read_text(encoding="utf-8")
    check_depth(text, bounds.depth, label)
    check_entries(text, label=label)
    return text


def loads_strict(text: str, *, label: str = "JSON", depth: int | None = None) -> Any:
    """``json.loads`` without ``NaN``, infinities, duplicate keys or deep nesting."""
    check_depth(text, depth if depth is not None else import_limits().depth, label)
    try:
        return json.loads(text, parse_constant=_no_constant, parse_float=_finite, object_pairs_hook=_unique)
    except RecursionError as exc:
        raise ImportLimitError(f"{label} is nested too deeply") from exc


def decode_row_metadata(row: dict[str, Any]) -> None:
    """Read embedded JSON objects before applying the row's visibility and merge rules."""
    for key in ("metadata", "metadata_json"):
        value = row.get(key)
        if isinstance(value, str) and value.lstrip().startswith("{"):
            row[key] = loads_strict(value, label=key)
    archive = row.get("archive")
    if isinstance(archive, dict) and isinstance(archive.get("memory"), dict):
        memory = dict(archive["memory"])
        decode_row_metadata(memory)
        row["archive"] = {**archive, "memory": memory}


def concept_export_row(row: dict[str, Any]) -> dict[str, Any]:
    """Give redaction and concept projection the same metadata for each copy."""
    out = dict(row)
    decode_row_metadata(out)
    archive = out.get("archive")
    archived = archive.get("memory") if isinstance(archive, dict) else None
    for copy in (out, archived):
        if not isinstance(copy, dict) or not isinstance(copy.get("metadata_json"), dict):
            continue
        alternate = copy.pop("metadata_json")
        primary = copy.get("metadata")
        if primary and alternate and primary != alternate:
            raise ValueError("metadata and metadata_json disagree on the memory to export")
        copy["metadata"] = primary or alternate
    return out


def read_json(path: Path, *, limit: int, label: str) -> Any:
    check_file_size(path, limit, label)
    text = path.read_text(encoding="utf-8")
    check_entries(text, label=label)
    return loads_strict(text, label=label)
