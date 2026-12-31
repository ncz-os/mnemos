"""MIF Container Profile: one ``*.corpus.json`` file carrying a whole bundle.

A container is a transport form of the Markdown bundle written by
:mod:`mnemos.portability.charon`, so packing and unpacking are lossless in both
directions. Each concept is a ``memory`` record that any MIF tool reads.
MNEMOS sidecar rows (history, graph, derived artifacts, deletion records)
travel in ``mnemos:*`` extensions, which other tools may carry but do not
interpret.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import os
import re
import shutil
import tempfile
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from mnemos.portability import charon, mif
from mnemos.portability.limits import (
    ImportLimitError,
    bounded_lines,
    check_depth,
    check_entries,
    check_file_size,
    import_limits,
    loads_strict,
    read_json,
)

CONTAINER_SUFFIX = ".corpus.json"
CONTAINER_PROFILE_VERSION = "0.1.0"
CONTAINER_CONTEXT = "https://mif-spec.dev/schema/container-context.jsonld"

#: Bundle files holding container content MNEMOS has no store for.
DOCUMENTS_FILE = "mif-documents.jsonl"
CORPUS_FILE = "mif-corpus.json"

_BUNDLE_KEY = "mnemos:bundle"
_DAG_KEY = "mnemos:versionDag"
#: Sidecar name -> extension that carries its rows.
_ROW_EXTENSIONS = {
    "memories": "mnemos:memories",
    "kg_triples": "mnemos:kgTriples",
    "compression": "mnemos:compressionManifest",
    "tombstones": "mnemos:tombstones",
    "compiled_records": "mnemos:compiledRecords",
    "compiled_audit": "mnemos:compiledAudit",
}
_DAG_SIDECARS = {"memory_versions": "versions", "memory_branches": "branches"}
_SAFE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def _iter_rows(path: Path, label: str) -> Iterator[Any]:
    """The rows of one JSONL file, each checked before the next is read."""
    if not path.is_file():
        raise ValueError(f"{label}: expected a regular file")
    bounds = import_limits()
    check_file_size(path, bounds.total_bytes, label)
    for count, line in enumerate(bounded_lines(path, bounds.record_bytes, label), start=1):
        if count > bounds.sidecar_rows:
            raise ImportLimitError(f"{label} holds more than {bounds.sidecar_rows} rows")
        yield loads_strict(line, label=label, depth=bounds.depth)


def _fixed_input(src: Path, name: str) -> Path | None:
    """A fixed-name bundle file, resolved like every path the manifest names."""
    path = charon._resolve_bundle_path(src, name)
    return path if path.is_file() else None


def _json_text(value: Any, label: str) -> str:
    """``value`` as one line of JSON, held to the size of one record."""
    text = json.dumps(value, ensure_ascii=False, allow_nan=False)
    limit = import_limits().record_bytes
    # Both a sidecar line and a container entry include one newline.
    if len(text.encode("utf-8", "surrogatepass")) + 1 > limit:
        raise ImportLimitError(f"{label} is larger than {limit} bytes")
    return text


class _Expansion:
    """Render the expanded files, counting the same bytes with or without an output directory."""

    def __init__(self, out: Path | None = None) -> None:
        self.out = out
        self.bounds = import_limits()
        self.written = 0
        self.reader_bytes = 0
        self.entries: list[dict[str, Any]] = []
        self.native_paths: dict[str, str] = {}

    def charge(self, text: str, *, read_by_import: bool = True) -> int:
        size = len(text.encode("utf-8"))
        self.written += size
        if read_by_import:
            self.reader_bytes += size
        if max(self.written, self.reader_bytes) > self.bounds.total_bytes:
            raise ImportLimitError(f"the expanded bundle is larger than {self.bounds.total_bytes} bytes")
        return size

    def write(self, rel: str, chunks: Iterable[str], *, file_limit: int | None = None) -> None:
        size = 0
        with contextlib.ExitStack() as stack:
            handle = None
            if self.out is not None:
                path = charon._resolve_bundle_path(self.out, rel)
                path.parent.mkdir(parents=True, exist_ok=True)
                handle = stack.enter_context(charon._private_export_open(path, encoding="utf-8", newline=""))
            for text in chunks:
                size += self.charge(text, read_by_import=rel not in (DOCUMENTS_FILE, CORPUS_FILE, charon.CONFIG_PATH))
                if file_limit is not None and size > file_limit:
                    raise ImportLimitError(f"{rel} is larger than {file_limit} bytes")
                if handle is not None:
                    handle.write(text)

    def rows(self, rel: str, rows: list[Any], label: str) -> None:
        self.write(rel, (_json_text(row, f"{label}[{i}]") + "\n" for i, row in enumerate(rows)))

    def memory(self, concept: dict[str, Any], index: int, rel: str, native: Any) -> None:
        held = (concept.get("properties") or {}).get("mnemos:id") or None
        mismatch = charon._manifest_mismatch({"mnemos_id": native}, {"id": held})
        if mismatch:
            raise ValueError(f"records[{index}]: {mismatch}")
        if held is not None:
            prior = self.native_paths.setdefault(str(held), rel)
            if prior != rel:
                raise ValueError(f"records[{index}]: names the same memory id as {prior}")
        text = _concept_text(concept, index, self.bounds.record_bytes)
        self.write(rel, [text])
        self.reader_bytes = charon._charge_concept(
            self.reader_bytes, len(text.encode("utf-8")), concept, self.bounds.total_bytes
        )
        self.entries.append(
            {"@id": concept["@id"], "conceptType": concept["conceptType"], "path": rel, "mnemos_id": native}
        )

    def finish(self, bundle: dict[str, Any], data: dict[str, Any], extensions: dict[str, Any]) -> None:
        # _check_completeness has verified each sidecar path and count.
        manifest = dict(bundle.get("manifest") or {"mif_version": charon.MIF_VERSION})
        manifest.update(concepts=self.entries, count=len(self.entries))
        encoder = json.JSONEncoder(ensure_ascii=False, indent=2)
        before = self.written
        self.write(charon.MANIFEST_NAME, encoder.iterencode(manifest), file_limit=self.bounds.file_bytes)
        if self.written - before > self.bounds.record_bytes:
            # The manifest joins each path and id into a single JSON array
            # entry. Check the formatted entries without joining the inventory.
            header = {key: value for key, value in manifest.items() if key != "concepts"}
            check_entries(encoder.encode(header), label=charon.MANIFEST_NAME)
            for index, entry in enumerate(self.entries):
                # Four spaces at this depth, including on continuation lines.
                text = "\n    " + encoder.encode(entry).replace("\n", "\n    ")
                if index == len(self.entries) - 1:
                    text += "\n  "
                if len(text.encode("utf-8")) > self.bounds.record_bytes:
                    raise ImportLimitError(f"{charon.MANIFEST_NAME} has an entry larger than the record limit")
        if isinstance(bundle.get("config"), str):
            self.write(charon.CONFIG_PATH, [bundle["config"]], file_limit=self.bounds.record_bytes)
        corpus = {
            key: value
            for key, value in data.items()
            if key not in ("@type", "containerProfileVersion", "records", "extensions")
        }
        if extensions:
            corpus["extensions"] = extensions
        if set(corpus) - {"@context"} or corpus.get("@context", CONTAINER_CONTEXT) != CONTAINER_CONTEXT:
            self.write(CORPUS_FILE, [json.dumps(corpus, ensure_ascii=False)], file_limit=self.bounds.file_bytes)


class _ContainerWriter:
    """Writes one container record by record, holding none of them.

    The file is refused as soon as it is larger than an import would read.
    """

    def __init__(self, handle: Any) -> None:
        self._handle = handle
        self.expansion = _Expansion()
        self._limit = min(import_limits().file_bytes, import_limits().total_bytes)
        self._written = 0

    def text(self, text: str) -> None:
        self._written += len(text.encode("utf-8", "surrogatepass"))
        if self._written > self._limit:
            raise ImportLimitError(f"the container is larger than {self._limit} bytes")
        self._handle.write(text)

    def value(self, value: Any, label: str, *, outer_depth: int) -> None:
        text = json.dumps(value, ensure_ascii=False, allow_nan=False)
        check_entries(text, label=label, outer_depth=outer_depth)
        self.text(text)

    def array(self, items: Iterable[Any], label: str) -> int:
        # Root, optional extensions and DAG objects, and the array itself.
        levels = 2 if label == "records" else 4 if label in _DAG_SIDECARS else 3
        depth = import_limits().depth - levels
        if depth < 0:
            raise ImportLimitError(f"{label} exceeds the container nesting limit")
        count = 0
        self.text("[")
        for item in items:
            if not isinstance(item, dict):
                raise ValueError(f"{label}[{count}] must be a JSON object")
            text = _json_text(item, f"{label}[{count}]")
            check_depth(text, depth, label)
            if label != "records":
                self.expansion.charge(text + "\n")
            elif item["kind"] == "document":
                self.expansion.charge(_json_text(item["payload"], DOCUMENTS_FILE) + "\n", read_by_import=False)
            self.text(("," if count else "") + "\n" + text)
            count += 1
        self.text("]")
        return count

    def member(self, key: str, *, first: bool = False) -> None:
        self.text(("" if first else ",") + "\n" + json.dumps(key) + ": ")


class _PathRegistry:
    """The concept paths of one container, compared as the unpacker compares them.

    Without case (some file systems do not keep it), and no path may be both a
    file and a directory.
    """

    def __init__(self) -> None:
        self._files: set[str] = set()
        self._directories: set[str] = set()

    def claim(self, rel: str, index: int) -> None:
        folded = rel.casefold()
        above = {parent.as_posix() for parent in PurePosixPath(folded).parents if parent.name}
        if folded in self._files or folded in self._directories or above & self._files:
            raise ValueError(f"records[{index}]: duplicate concept")
        self._files.add(folded)
        self._directories |= above


def _memory_records(
    src: Path,
    listed: list[str],
    paths: dict[str, str],
    total: int,
    expansion: _Expansion,
    native_by_path: dict[str, str],
) -> Iterator[dict[str, Any]]:
    """One record per concept file; ``paths`` is filled in as they are read."""
    bounds = import_limits()
    claimed = _PathRegistry()
    for index, rel in enumerate(listed):
        # What the unpacker would refuse is refused before the file is written.
        claimed.claim(_target_path(rel, index), index)
        path = charon._resolve_bundle_path(src, rel)
        if not path.is_file():
            raise ValueError(f"{rel}: expected a regular file")
        physical = check_file_size(path, bounds.record_bytes, rel)
        concept = _container_concept(mif.markdown_to_concept(path.read_text(encoding="utf-8")), index)
        total = charon._charge_concept(total, physical, concept, bounds.total_bytes)
        native = native_by_path.get(rel) if native_by_path else (concept.get("properties") or {}).get("mnemos:id")
        expansion.memory(concept, index, rel, native)
        if concept["@id"] in paths:
            raise ValueError(f"duplicate @id, also used by {paths[concept['@id']]}: {rel}")
        paths[concept["@id"]] = rel
        yield {"kind": "memory", "payload": concept}


def pack_container(bundle_dir: str | Path, out_file: str | Path) -> dict[str, int]:
    """Write ``bundle_dir`` as one container file and return record counts.

    The file appears under its name only once it is complete.
    """
    src = Path(bundle_dir)
    if (src / charon._INCOMPLETE_EXPORT).exists():
        raise ValueError("incomplete MIF export")
    bounds = import_limits()
    manifest = charon._read_manifest(src)
    inventory = manifest.get("concepts") if manifest is not None else []
    if not isinstance(inventory, list) or not all(
        isinstance(entry, dict) and isinstance(entry.get("path"), str) for entry in inventory
    ):
        raise ValueError("every manifest concept requires a path")
    listed = [entry["path"] for entry in inventory]
    # The memory id the manifest records for each file travels with the file.
    native_by_path = {
        entry["path"]: str(entry["mnemos_id"])
        for entry in inventory
        if entry.get("mnemos_id") is not None
    }
    if manifest is None:
        manifest = {}
        listed = sorted(
            path.relative_to(src).as_posix() for path in src.rglob("*.md") if path.name not in mif.RESERVED_FILENAMES
        )
    documents = _fixed_input(src, DOCUMENTS_FILE)
    corpus_path = _fixed_input(src, CORPUS_FILE)
    config = _fixed_input(src, charon.CONFIG_PATH)
    inputs = [charon._resolve_bundle_path(src, rel) for rel in listed]
    inputs.extend(path for path in (documents, corpus_path, config) if path is not None)
    total = charon._check_bundle_bytes(src, manifest, inputs)
    held = 0
    if documents is not None:
        for held, document in enumerate(_iter_rows(documents, DOCUMENTS_FILE), start=1):
            if not isinstance(document, dict):
                raise ValueError(f"{DOCUMENTS_FILE} row {held} must be a JSON object")
    if len(listed) + held > bounds.records:
        raise ImportLimitError(f"bundle holds more than {bounds.records} records")
    corpus: dict[str, Any] = (
        read_json(corpus_path, limit=bounds.file_bytes, label=CORPUS_FILE) if corpus_path is not None else {}
    )
    if not isinstance(corpus, dict) or not isinstance(corpus.get("extensions", {}), dict):
        raise ValueError(f"{CORPUS_FILE} and its extensions must be objects")
    sidecars = charon._declared_sidecars(manifest)
    unknown = sorted(set(sidecars) - set(_ROW_EXTENSIONS) - set(_DAG_SIDECARS))
    if unknown:
        raise ValueError(f"bundle declares an unknown sidecar: {', '.join(unknown)}")
    files = {name: charon._sidecar_path(src, name, spec) for name, spec in sidecars.items()}
    for name, spec in sidecars.items():
        spec["path"] = f"{charon.SIDECAR_DIR}/{charon.SIDECAR_FILES[name]}"

    paths: dict[str, str] = {}
    target = Path(out_file)
    charon._require_unlinked_ancestors(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, staged = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".partial", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            writer = _ContainerWriter(handle)
            writer.text("{")
            head = {
                **{key: value for key, value in corpus.items() if key not in ("extensions", "records")},
                "@context": corpus.get("@context", CONTAINER_CONTEXT),
                "@type": "MemoryCorpus",
                "containerProfileVersion": CONTAINER_PROFILE_VERSION,
            }
            for index, (key, value) in enumerate(head.items()):
                writer.member(key, first=not index)
                writer.value(value, key, outer_depth=1)
            writer.member("records")
            document_records: Iterable[Any] = (
                ({"kind": "document", "payload": row} for row in _iter_rows(documents, DOCUMENTS_FILE))
                if documents is not None
                else ()
            )
            memories = _memory_records(src, listed, paths, total, writer.expansion, native_by_path)
            writer.array(itertools.chain(document_records, memories), "records")
            writer.member("extensions")
            writer.text("{")
            writer.member(_BUNDLE_KEY, first=True)
            stated: dict[str, Any] = {
                "manifest": {key: value for key, value in manifest.items() if key != "concepts"},
                "paths": paths,
            }
            if native_by_path:
                stated["native_ids"] = {
                    concept_id: native_by_path[rel] for concept_id, rel in paths.items() if rel in native_by_path
                }
            # The conformance statement travels as it was written.
            if config is not None:
                check_file_size(config, bounds.record_bytes, charon.CONFIG_PATH)
                stated["config"] = config.read_text(encoding="utf-8")
            writer.value(stated, _BUNDLE_KEY, outer_depth=2)
            native = {_BUNDLE_KEY, _DAG_KEY, *_ROW_EXTENSIONS.values()}
            for key, value in (corpus.get("extensions") or {}).items():
                if key in native:
                    raise ValueError(f"{CORPUS_FILE} names a reserved extension: {key}")
                writer.member(key)
                writer.value(value, key, outer_depth=2)
            counts = {}
            for name, key in _ROW_EXTENSIONS.items():
                if name in files:
                    writer.member(key)
                    counts[name] = writer.array(_iter_rows(files[name], name), name)
            dag = [(name, key) for name, key in _DAG_SIDECARS.items() if name in files]
            if dag:
                writer.member(_DAG_KEY)
                writer.text("{")
                for index, (name, key) in enumerate(dag):
                    writer.member(key, first=not index)
                    counts[name] = writer.array(_iter_rows(files[name], name), name)
                writer.text("\n}")
            writer.text("\n}\n}\n")
            _check_completeness(stated, counts, list(paths))
            writer.expansion.finish(stated, head, corpus.get("extensions") or {})
        os.replace(staged, target)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(staged)
        raise
    return {"memories": len(paths), "documents": held}


def _record_path(concept: dict[str, Any]) -> str:
    """A bundle path for a concept the container gives none."""
    name = str(concept["@id"]).removeprefix("urn:mif:")
    if not _SAFE_NAME.fullmatch(name):
        name = str(uuid.uuid5(mif.MNEMOS_UUID_NAMESPACE, str(concept["@id"])))
    kind = str(concept.get("conceptType"))
    return f"{kind if _SAFE_NAME.fullmatch(kind) else 'semantic'}/{name}.md"


def _target_path(rel: Any, index: int) -> str:
    """A record's path in the bundle, or an error naming the record.

    Only the plain relative form is accepted, outside the names and
    directories the bundle keeps for itself, so one path is one file.
    """
    if not isinstance(rel, str):
        raise ValueError(f"records[{index}]: path is not text")
    if len(rel.encode("utf-8", "surrogatepass")) > mif.MAX_CONCEPT_PATH_BYTES:
        raise ImportLimitError(f"records[{index}]: path is longer than {mif.MAX_CONCEPT_PATH_BYTES} bytes")
    parts = PurePosixPath(rel).parts
    if (
        not rel
        or "\\" in rel
        or any(ord(char) < 32 for char in rel)
        or rel.splitlines() != [rel]
        or "/".join(parts) != rel
        or rel.startswith("/")
        or any(part.startswith(".") for part in parts)
    ):
        raise ValueError(f"records[{index}]: not a plain relative path")
    if not parts[-1].endswith(".md") or parts[-1].lower() in {name.lower() for name in mif.RESERVED_FILENAMES}:
        raise ValueError(f"records[{index}]: path is not a concept file")
    if parts[0].lower() in {charon.SIDECAR_DIR.lower(), charon.MANIFEST_NAME.lower(), CORPUS_FILE, DOCUMENTS_FILE}:
        raise ValueError(f"records[{index}]: path is reserved")
    return rel


def _container_concept(payload: dict[str, Any], index: int) -> dict[str, Any]:
    """The concept a memory record carries, checked as it was written."""
    concept = dict(payload)
    legacy = concept.pop("memoryType", None)
    if legacy is not None and concept.setdefault("conceptType", legacy) != legacy:
        raise ValueError(f"records[{index}]: conceptType and memoryType differ")
    for name, alias in (("@id", "id"), ("conceptType", "type")):
        if alias in concept:
            stated = concept.pop(alias)
            wanted = concept.get(name)
            if stated != wanted and not (alias == "id" and f"urn:mif:{stated}" == wanted):
                raise ValueError(f"records[{index}]: {name} and {alias} differ")
    if not isinstance(concept.get("content"), str) or not concept["content"].strip():
        raise ValueError(f"records[{index}]: content must be nonblank text")
    concept = mif.normalize_legacy_properties(concept)
    errors = mif.validate_concept(concept)
    if errors:
        raise ValueError(f"records[{index}]: not a memory concept: " + "; ".join(errors[:5]))
    return concept


def _concept_text(concept: dict[str, Any], index: int, limit: int) -> str:
    """The bounded Markdown file an unpacker will write for one record."""
    try:
        text = mif.concept_to_markdown(concept)
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError(f"records[{index}]: not a memory concept") from exc
    if len(text.encode("utf-8")) > limit:
        raise ImportLimitError(f"records[{index}] is larger than {limit} bytes")
    try:
        mif._split_frontmatter(text)
    except (ValueError, yaml.YAMLError) as exc:
        raise ValueError(f"records[{index}]: {exc}") from exc
    return text


def _check_completeness(bundle: dict[str, Any], counts: dict[str, int], ids: list[str]) -> None:
    """Hold the container to what the bundle it was packed from declared.

    A container that carries sidecar rows must say so completely: rows an
    importer would leave unread are an error, not an omission. One without
    any may come from another tool and declare nothing.
    """
    manifest, paths = bundle.get("manifest"), bundle.get("paths")
    if "manifest" in bundle and not isinstance(manifest, dict):
        raise ValueError("the container's manifest must be an object")
    if "paths" in bundle and not isinstance(paths, dict):
        raise ValueError("the container's paths must be an object")
    if counts:
        if not isinstance(manifest, dict) or not isinstance(paths, dict):
            raise ValueError("the container holds sidecar rows but not the manifest of their bundle")
        if manifest.get("sidecars_included") is not True:
            raise ValueError("the container holds sidecar rows its bundle does not state as included")
        if type(manifest.get("count")) is not int:
            raise ValueError("the bundle does not declare its memory count")
    if isinstance(paths, dict) and set(paths) != set(ids):
        raise ValueError("the container's memory records are not the ones its bundle declares")
    native_ids = bundle.get("native_ids")
    if native_ids is not None and (
        not isinstance(native_ids, dict)
        or not set(native_ids) <= set(ids)
        or not all(isinstance(value, str) and value for value in native_ids.values())
    ):
        raise ValueError("the container's memory ids are not a mapping from its memory records")
    if not isinstance(manifest, dict):
        return
    if "count" in manifest and (type(manifest["count"]) is not int or manifest["count"] != len(ids)):
        raise ValueError(f"the bundle declares {manifest['count']} memories; the container holds {len(ids)}")
    declared = charon._declared_sidecars(manifest)
    if set(declared) != set(counts):
        differing = ", ".join(sorted(set(declared) ^ set(counts)))
        raise ValueError(f"the container's sidecars are not the ones its bundle declares: {differing}")
    for name, spec in declared.items():
        count = spec.get("count") if isinstance(spec, dict) else None
        if type(count) is not int:
            raise ValueError(f"the bundle does not declare how many {name} rows it holds")
        if spec.get("path") != f"{charon.SIDECAR_DIR}/{charon.SIDECAR_FILES[name]}":
            raise ValueError(f"the bundle declares {name} under a path that is not its own")
        if count != counts[name]:
            raise ValueError(f"the bundle declares {count} {name} rows; the container holds {counts[name]}")


def unpack_container(container_file: str | Path, out_dir: str | Path) -> dict[str, int]:
    """Expand a container into a new bundle directory and return record counts.

    ``out_dir`` must be absent or an empty directory, and not a link. The
    file's size, nesting, record and row counts are checked against
    :func:`~mnemos.portability.limits.import_limits`. The bundle is written
    next to ``out_dir`` and moved there once complete, so a container that is
    refused leaves nothing behind.
    """
    out = Path(out_dir)
    charon._require_fresh_output(out)
    out = out.absolute()
    out.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{out.name}.", suffix=".partial", dir=out.parent))
    try:
        counts = _expand(Path(container_file), staging)
        if out.exists():
            out.rmdir()
        os.rename(staging, out)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return counts


def _expand(container_file: Path, out: Path) -> dict[str, int]:
    bounds = import_limits()
    data = read_json(container_file, limit=min(bounds.file_bytes, bounds.total_bytes), label="container")
    if not isinstance(data, dict) or data.get("@type") != "MemoryCorpus" or not isinstance(data.get("records"), list):
        raise ValueError("not a MIF container: expected a MemoryCorpus with a records array")
    version = str(data.get("containerProfileVersion") or "")
    if version.split(".")[0] != CONTAINER_PROFILE_VERSION.split(".")[0]:
        raise ValueError(f"unsupported containerProfileVersion: {version or 'missing'}")
    source_records = data.pop("records")
    if len(source_records) > bounds.records:
        raise ImportLimitError(f"container holds more than {bounds.records} records")
    if data.get("extensions") is not None and not isinstance(data["extensions"], dict):
        raise ValueError("container extensions is not an object")
    extensions = dict(data.pop("extensions", None) or {})
    bundle = extensions.pop(_BUNDLE_KEY, None)
    if bundle is not None and not isinstance(bundle, dict):
        raise ValueError(f"{_BUNDLE_KEY} is not an object")
    bundle = bundle or {}
    paths = bundle.get("paths") if isinstance(bundle.get("paths"), dict) else {}
    # ``None``: written before the mapping was kept; each record then speaks for itself.
    native_ids = bundle.get("native_ids") if isinstance(bundle.get("native_ids"), dict) else None
    dag = extensions.pop(_DAG_KEY, {})
    if not isinstance(dag, dict):
        raise ValueError(f"{_DAG_KEY} is not an object")
    rows_by_sidecar = {name: extensions.pop(key) for name, key in _ROW_EXTENSIONS.items() if key in extensions}
    rows_by_sidecar.update({name: dag[key] for name, key in _DAG_SIDECARS.items() if key in dag})
    for name, rows in rows_by_sidecar.items():
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise ValueError(f"{name} is not a list of objects")
        if len(rows) > bounds.sidecar_rows:
            raise ImportLimitError(f"{name} holds more than {bounds.sidecar_rows} rows")
    memory_ids = [
        str(record["payload"].get("@id"))
        for record in source_records
        if isinstance(record, dict) and record.get("kind") == "memory" and isinstance(record.get("payload"), dict)
    ]
    _check_completeness(bundle, {key: len(rows) for key, rows in rows_by_sidecar.items()}, memory_ids)
    expansion = _Expansion(out)
    documents: list[Any] = []
    claimed = _PathRegistry()
    identities: set[str] = set()
    for index in range(len(source_records)):
        record, source_records[index] = source_records[index], None
        payload = record.get("payload") if isinstance(record, dict) else None
        kind = record.get("kind") if isinstance(record, dict) else None
        if kind == "document" and isinstance(payload, dict):
            documents.append(payload)
            continue
        if kind != "memory" or not isinstance(payload, dict) or not payload.get("@id"):
            raise ValueError(f"records[{index}]: expected a memory or document record")
        if str(payload["@id"]) in identities:
            raise ValueError(f"records[{index}]: duplicate memory @id")
        identities.add(str(payload["@id"]))
        concept = _container_concept(payload, index)
        rel = paths.get(concept["@id"], _record_path(concept))
        rel = _target_path(rel, index)
        claimed.claim(rel, index)
        # The manifest keeps naming the memory each file was written from, so
        # a record that no longer states it is noticed when the bundle is read.
        if native_ids is not None:
            native = native_ids.get(concept["@id"])
        else:
            native = (concept.get("properties") or {}).get("mnemos:id")
        expansion.memory(concept, index, rel, native)

    for name, rows in rows_by_sidecar.items():
        expansion.rows(f"{charon.SIDECAR_DIR}/{charon.SIDECAR_FILES[name]}", rows, name)
    if documents:
        expansion.rows(DOCUMENTS_FILE, documents, DOCUMENTS_FILE)
    expansion.finish(bundle, data, extensions)
    return {"memories": len(expansion.entries), "documents": len(documents)}
