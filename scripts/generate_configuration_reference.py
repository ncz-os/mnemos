#!/usr/bin/env python3
"""Generate docs/CONFIGURATION.md from the typed settings in mnemos/core/config.py.

The reference is built from the code, so it cannot drift: every settings
section comes from ``Settings.model_fields``, every field's environment
names come from its validation alias, its default from the field, and its
note from the comment block written above the field in the source.
Variables that the code reads outside the typed settings (through
``runtime_env_value`` and similar) are listed in a separate section found by
scanning the package for ``MNEMOS_*`` string literals.

Sections are grouped for readers, and a few variables carry a hand-written
lead note, by ``docs/configuration_groups.toml``. A
section that no group names is an error, so adding a settings section forces
a decision about where it is documented.

Usage:
    python scripts/generate_configuration_reference.py            # write
    python scripts/generate_configuration_reference.py --check    # exit 1 if stale
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
GROUPS_FILE = REPO / "docs" / "configuration_groups.toml"
OUTPUT = REPO / "docs" / "CONFIGURATION.md"
CONFIG_SOURCE = REPO / "mnemos" / "core" / "config.py"

#: Names whose value must never be printed, even as a default.
_SECRET_RE = re.compile(r"(PASSPHRASE|PASSWORD|SECRET|TOKEN|API_KEY|_KEY$|DSN|PRIVATE)", re.IGNORECASE)
#: Matches an environment variable name used as a string literal in code.
_ENV_LITERAL_RE = re.compile(r"^MNEMOS_[A-Z0-9_]+$")
_MAX_NOTE = 600
#: Names that match the secret pattern but hold a budget or a switch.
_NOT_SECRET_RE = re.compile(r"(TOKEN_BUDGET|_TOKENS$|ALLOW_PRIVATE)")

#: Fields filled by a default factory, whose variable name is not the field name.
_FACTORY_ENV_NAMES = {
    ("_AuditSettings", "require_session_secret"): "MNEMOS_REQUIRE_SESSION_SECRET",
    ("_AuditSettings", "require_chain_key"): "MNEMOS_REQUIRE_AUDIT_CHAIN_KEY",
    ("_AuditSettings", "chain"): "MNEMOS_AUDIT_CHAIN",
    ("_AuditSettings", "root_private_key"): "MNEMOS_AUDIT_ROOT_PRIVKEY",
    ("_HiveMindSettings", "system_hive_url"): "HIVE_URL",
    ("_HiveMindSettings", "mcp_hive_url"): "HIVE_URL",
    ("_HiveMindSettings", "mcp_mnemos_url"): "MNEMOS_URL",
    ("_HiveMindSettings", "mcp_mnemos_token"): "MNEMOS_TOKEN",
    ("_HiveMindSettings", "mcp_port"): "PORT",
}
#: Fields computed by the settings classes, not read from a variable.
_COMPUTED_FIELDS = {("_ServerSettings", "base_configured"), ("_ServicesSettings", "resolution")}
#: MNEMOS_* literals that name streams, buckets, errors or prefixes, not variables.
_NOT_VARIABLES = {
    "MNEMOS_CONSULTATION",
    "MNEMOS_FEDERATION",
    "MNEMOS_MEMORY",
    "MNEMOS_PANTHEON",
    "MNEMOS_PANTHEON_DISPATCH",
    "MNEMOS_WEBHOOK",
    "MNEMOS_WEBHOOKS_OUTBOX",
    "MNEMOS_GRAEAE_CONCURRENCY",
    "MNEMOS_GRAEAE_RATE_LIMIT",
    "MNEMOS_EMBED_DIM_REFUSE",
    "MNEMOS_KNEMON_",
}


def _clean_environment() -> None:
    """Import with no MNEMOS settings in the environment so defaults are stable."""
    for name in list(os.environ):
        if name.startswith(("MNEMOS_", "PG_")) or name in {"DATABASE_DSN", "DATABASE_URL", "PERSISTENCE_BACKEND"}:
            del os.environ[name]
    os.environ["HOME"] = "/home/user"


def _field_comments(source: str) -> dict[tuple[str, str], str]:
    """Map (class name, field name) to the comment block directly above the field."""
    lines = source.splitlines()
    tree = ast.parse(source)
    found: dict[tuple[str, str], str] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        for item in node.body:
            if not isinstance(item, ast.AnnAssign) or not isinstance(item.target, ast.Name):
                continue
            block: list[str] = []
            index = item.lineno - 2
            while index >= 0 and lines[index].lstrip().startswith("#"):
                block.append(lines[index].lstrip().lstrip("#").strip())
                index -= 1
            block.reverse()
            text = " ".join(part for part in block if part)
            if text:
                found[(node.name, item.target.id)] = text
    return found


def _env_names(model: Any, name: str, field: Any) -> list[str]:
    alias = field.validation_alias
    if alias is None:
        prefix = model.model_config.get("env_prefix", "") or ""
        return [f"{prefix}{name}".upper()]
    if isinstance(alias, str):
        return [alias]
    choices = getattr(alias, "choices", None) or []
    names: list[str] = []
    for choice in choices:
        if isinstance(choice, str):
            names.append(choice)
        elif getattr(choice, "path", None):
            names.append(str(choice.path[0]))
    return names


def _format_default(names: list[str], field: Any) -> str:
    if field.default_factory is not None:
        return "computed"
    default = field.default
    if any(_SECRET_RE.search(n) and not _NOT_SECRET_RE.search(n) for n in names):
        return "empty" if default in ("", None) else "set (not shown)"
    if default is None:
        return "unset"
    if isinstance(default, bool):
        return "`true`" if default else "`false`"
    if isinstance(default, str):
        return f"`{default}`" if default else "empty"
    if isinstance(default, (int, float)):
        return f"`{default}`"
    text = repr(default)
    return f"`{text}`" if len(text) <= 60 else "see code"


def _note(text: str) -> str:
    text = re.sub(r"\s+", " ", text).strip().replace("|", "\\|")
    if len(text) > _MAX_NOTE:
        text = text[: _MAX_NOTE - 1].rstrip() + "…"
    return text


def _collect_settings(extra_notes: dict[str, str]) -> tuple[dict[str, list[dict[str, str]]], set[str]]:
    _clean_environment()
    sys.path.insert(0, str(REPO))
    from mnemos.core import config  # noqa: PLC0415 - imported after the environment is cleaned

    comments = _field_comments(CONFIG_SOURCE.read_text(encoding="utf-8"))
    sections: dict[str, list[dict[str, str]]] = {}
    known: set[str] = set()
    for section, outer in config.Settings.model_fields.items():
        model = outer.annotation
        if not hasattr(model, "model_fields"):
            continue
        rows: list[dict[str, str]] = []
        for name, field in model.model_fields.items():
            if (model.__name__, name) in _COMPUTED_FIELDS:
                continue
            factory_name = _FACTORY_ENV_NAMES.get((model.__name__, name))
            names = [factory_name] if factory_name else _env_names(model, name, field)
            known.update(names)
            note = field.description or comments.get((model.__name__, name), "")
            added = extra_notes.get(names[0], "")
            if added:
                note = f"{added} {note}".strip()
            rows.append(
                {
                    "names": ", ".join(f"`{n}`" for n in names),
                    "toml": f"`[{section}] {name}`",
                    "default": _format_default(names, field),
                    "note": _note(note),
                }
            )
        sections[section] = rows
    return sections, known


def _other_variables(known: set[str]) -> list[tuple[str, str]]:
    """MNEMOS_* literals in the package that are not typed settings, with the first file using them."""
    seen: dict[str, str] = {}
    for path in sorted((REPO / "mnemos").rglob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except SyntaxError:
            continue
        rel = path.relative_to(REPO).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and _ENV_LITERAL_RE.match(node.value):
                if node.value not in known and node.value not in seen and node.value not in _NOT_VARIABLES:
                    seen[node.value] = rel
    return sorted(seen.items())


def render() -> str:
    groups = tomllib.loads(GROUPS_FILE.read_text(encoding="utf-8"))
    sections, known = _collect_settings(groups.get("notes", {}))
    placed: list[str] = []
    out: list[str] = [
        "# Configuration reference",
        "",
        "<!-- Generated by scripts/generate_configuration_reference.py. Do not edit by hand: "
        "change the settings in mnemos/core/config.py or the grouping in docs/configuration_groups.toml, "
        "then run the script. -->",
        "",
        groups["intro"].strip(),
        "",
        "Secret values are never printed here. A default shown as `set (not shown)` means the code supplies one.",
        "",
    ]
    for group in groups["group"]:
        out += [f"## {group['title']}", "", group["intro"].strip(), ""]
        for section in group["sections"]:
            if section not in sections:
                raise SystemExit(f"configuration_groups.toml names unknown section {section!r}")
            placed.append(section)
            out += [
                f"### `{section}`",
                "",
                "| Environment variable | Default | TOML key | Notes |",
                "|---|---|---|---|",
            ]
            for row in sections[section]:
                out.append(f"| {row['names']} | {row['default']} | {row['toml']} | {row['note']} |")
            out.append("")
    missing = sorted(set(sections) - set(placed))
    if missing:
        raise SystemExit(f"settings sections not placed in any group of docs/configuration_groups.toml: {missing}")
    duplicates = sorted({s for s in placed if placed.count(s) > 1})
    if duplicates:
        raise SystemExit(f"settings sections placed in more than one group: {duplicates}")
    other = _other_variables(known)
    out += [
        "## Other environment variables",
        "",
        "These are read directly by the code named beside them rather than through the typed settings above.",
        "",
        "| Environment variable | First used in |",
        "|---|---|",
    ]
    out += [f"| `{name}` | `{path}` |" for name, path in other]
    out.append("")
    return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="exit 1 when docs/CONFIGURATION.md is stale")
    args = parser.parse_args()
    text = render()
    if args.check:
        current = OUTPUT.read_text(encoding="utf-8") if OUTPUT.exists() else ""
        if current != text:
            print(
                "docs/CONFIGURATION.md is stale: run python scripts/generate_configuration_reference.py",
                file=sys.stderr,
            )
            return 1
        print("configuration reference is current")
        return 0
    OUTPUT.write_text(text, encoding="utf-8")
    print(f"wrote {OUTPUT.relative_to(REPO)} ({len(text.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
