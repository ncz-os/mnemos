#!/usr/bin/env python3
"""Render the V8 punch-list Markdown table from its JSON source."""

from __future__ import annotations

import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs/v8-status/V8-PUNCHLIST.json"
DESTINATION = ROOT / "docs/v8-status/V8-PUNCHLIST.md"


def _cell(value: object) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def render() -> str:
    data = json.loads(SOURCE.read_text(encoding="utf-8"))
    lines = [
        "# MNEMOS 8 punch list",
        "",
        "Single list of everything MNEMOS 8 needs. 8.0 must support every engine we ship (sqlite, postgres, mysql, mariadb, oracle, db2). Status values: merged, dispatched (Hive job id prefix in `hive_jobs`), lane-c-direct, lane-b, queued, queued-after-merge, blocked, needs-decision, deferred.",
        "",
        "Generated from `V8-PUNCHLIST.json`; edit the JSON, not this table.",
        "",
        "| Id | Area | Item | Engines | Size | Status | Hive jobs | Depends on |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for item in data["items"]:
        jobs = ", ".join(item.get("hive_jobs", []))
        dependencies = ", ".join(item.get("depends_on", [])) or item.get("note", "")
        cells = (
            item["id"],
            item["area"],
            item["title"],
            item.get("engines", ""),
            item["size"],
            item["status"],
            jobs,
            dependencies,
        )
        lines.append("| " + " | ".join(_cell(cell) for cell in cells) + " |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    DESTINATION.write_text(render(), encoding="utf-8")
