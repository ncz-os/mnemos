"""Bounded reads from a configured local directory."""

from __future__ import annotations

import fnmatch
import os
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from typing import Any

from mnemos.domain.intake.connector import FetchLimits, FetchedAt, FetchedDocument, FetchRefusal, IntakeConnector


class LocalDirectoryConnector(IntakeConnector):
    name = "local_directory"

    async def validate_config(self, config: Mapping[str, Any]) -> dict[str, Any]:
        path = config.get("path")
        pattern = config.get("glob", "*")
        max_files = config.get("max_files", 500)
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty directory")
        if not isinstance(pattern, str) or not pattern or "/" in pattern or "\\" in pattern:
            raise ValueError("glob must be a filename pattern")
        if isinstance(max_files, bool) or not isinstance(max_files, int) or not 1 <= max_files <= 10000:
            raise ValueError("max_files must be between 1 and 10000")
        root = Path(path).resolve(strict=True)
        if not root.is_dir():
            raise ValueError("path must be a directory")
        return {"root": root, "glob": pattern, "max_files": max_files}

    async def fetch(self, cfg: Any, *, since: FetchedAt | None, limits: FetchLimits) -> FetchedDocument | FetchRefusal:
        refusal = None
        async for item in self.enumerate(cfg, since=since, limits=limits):
            if isinstance(item, FetchedDocument):
                return item
            refusal = item
        return refusal or FetchRefusal("no_match")

    async def enumerate(
        self, cfg: Any, *, since: FetchedAt | None, limits: FetchLimits
    ) -> AsyncIterator[FetchedDocument | FetchRefusal]:
        root: Path = cfg["root"]
        try:
            candidates = sorted(root.iterdir(), key=lambda item: item.name)
            candidates = [p for p in candidates if fnmatch.fnmatchcase(p.name, cfg["glob"])][: cfg["max_files"]]
            for path in candidates:
                if path.is_symlink():
                    yield FetchRefusal("path_refused")
                    continue
                try:
                    resolved = path.resolve(strict=True)
                    if resolved.parent != root or not resolved.is_file():
                        yield FetchRefusal("path_refused")
                        continue
                except (OSError, ValueError):
                    yield FetchRefusal("transport_failure")
                    continue
                try:
                    file_size = resolved.stat().st_size
                except OSError:
                    yield FetchRefusal("transport_failure")
                    continue
                if file_size > limits.max_bytes:
                    yield FetchRefusal("size_bound")
                    continue
                try:
                    fd = os.open(resolved, os.O_RDONLY | os.O_NOFOLLOW)
                except OSError:
                    yield FetchRefusal("transport_failure")
                    continue
                try:
                    with os.fdopen(fd, "rb") as stream:
                        content = stream.read(limits.max_bytes + 1)
                except OSError:
                    yield FetchRefusal("transport_failure")
                    continue
                if len(content) > limits.max_bytes:
                    yield FetchRefusal("size_bound")
                    continue
                title = next(
                    (
                        line.lstrip("# ").strip()
                        for line in content.decode("utf-8", "replace").splitlines()
                        if line.startswith("#")
                    ),
                    None,
                )
                yield FetchedDocument(content, resolved.relative_to(root).as_posix(), title=title)
            if not candidates:
                return
        except (OSError, ValueError):
            yield FetchRefusal("transport_failure")
