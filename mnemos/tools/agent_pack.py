"""CLI operations for PINAKES agent-pack artifacts."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import httpx

from mnemos.core.config import get_settings
from mnemos.domain.pinakes.agent_pack import verify_pack


def _request(method: str, path: str, *, params: dict[str, Any] | None = None,
             body: dict[str, Any] | None = None) -> Any:
    settings = get_settings().server
    if not settings.base_configured:
        raise ValueError("MNEMOS_BASE is not set")
    headers = {"Authorization": f"Bearer {settings.api_key}"} if settings.api_key else {}
    response = httpx.request(method, settings.base.rstrip("/") + path, params=params,
                             json=body, headers=headers, timeout=60)
    response.raise_for_status()
    return response.json() if response.content else {}


def _safe_child(root: Path, relative: object) -> Path:
    """Resolve a manifest or envelope path under ``root`` or refuse it."""
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise ValueError(f"invalid pack path: {relative!r}")
    target = (root / relative).resolve()
    if root.resolve() != target and root.resolve() not in target.parents:
        raise ValueError(f"pack path escapes the pack directory: {relative!r}")
    return target


def _read_pack(path: Path) -> tuple[dict[str, Any], dict[str, str]]:
    if path.is_dir():
        manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        entries = {str(row["path"]): _safe_child(path, row["path"]).read_text(encoding="utf-8")
                   for row in manifest.get("entries", [])}
        return manifest, entries
    envelope = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(envelope.get("entries"), dict):
        return envelope["manifest"], envelope["entries"]
    return envelope["manifest"], {row["path"]: row["content"] for row in envelope.get("entries", [])}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mnemos agent-pack")
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export")
    export.add_argument("--namespace", required=True)
    export.add_argument("--tier", type=int, choices=range(3))
    export.add_argument("--state")
    export.add_argument("--limit", type=int, default=1000)
    export.add_argument("--out", required=True, type=Path)
    verify = commands.add_parser("verify")
    verify.add_argument("directory", type=Path)
    imp = commands.add_parser("import")
    imp.add_argument("--in", dest="source", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "export":
            params = {"namespace": args.namespace, "limit": args.limit}
            if args.tier is not None:
                params["tier"] = args.tier
            if args.state:
                params["state"] = args.state
            envelope = _request("GET", "/v1/pinakes/packs/export", params=params)
            args.out.mkdir(parents=True, exist_ok=True)
            (args.out / "manifest.json").write_text(
                json.dumps(envelope["manifest"], sort_keys=True, indent=2) + "\n", encoding="utf-8")
            for entry in envelope["entries"]:
                target = _safe_child(args.out, entry["path"])
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(entry["content"], encoding="utf-8", newline="\n")
            (args.out / "accounting.json").write_text(
                json.dumps(envelope.get("accounting", {}), sort_keys=True, indent=2) + "\n", encoding="utf-8")
            return 0
        manifest, entries = _read_pack(args.directory if args.command == "verify" else args.source)
        if args.command == "verify":
            result = verify_pack(manifest, entries)
            if result.ok:
                print("ok")
                return 0
            print(",".join(result.drift_codes), file=sys.stderr)
            return 1
        result = _request("POST", "/v1/pinakes/packs/import", body={
            "namespace": manifest.get("namespace"), "manifest": manifest,
            "entries": [{"path": p, "content": c} for p, c in entries.items()],
        })
        print(json.dumps(result, sort_keys=True))
        return 0
    except (OSError, ValueError, httpx.HTTPError, KeyError, TypeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
