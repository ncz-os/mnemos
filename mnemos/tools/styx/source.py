"""Producing the bundle STYX backs up.

Two source modes, both strictly local to the host running STYX — neither
reaches across the network to another instance's data:

``backend``
    Opens the host's own store and exports in-process through
    :func:`mnemos.portability.charon.export_bundle_from_backend` with
    ``include_vault=True, redact_vault=False``. This is the complete backup,
    and it is the mode the ``include_vault`` capability exists for.

``http``
    Streams the host's OWN service export endpoint on loopback. This exists
    because the pooled backends (Oracle, Postgres, Db2, MySQL/MariaDB) build
    their connection pools inside the service's FastAPI lifespan; faithfully
    reconstructing that pool configuration in a separate cron-like process
    is fragile and would drift. Talking to the local service instead reuses
    the exact code path the instance already runs, and stays per-host: no
    cross-host credentials, no cross-host reachability.

The endpoint is required to be loopback unless the operator explicitly opts
out, so a misconfiguration cannot quietly turn per-host STYX into the
centralised puller the design rejected.
"""

from __future__ import annotations

import ipaddress
import json
import logging
import os
import tarfile
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

logger = logging.getLogger(__name__)

from mnemos.tools.styx.config import SOURCE_BACKEND, SOURCE_HTTP, StyxConfig
from mnemos.tools.styx.errors import StyxConfigError, StyxError
from mnemos.tools.export_stream import completion_count_matches

#: What a store without any vector is provisioned with.
_DEFAULT_WIDTH = 768
_STREAM_CHUNK = 1024 * 256
_HTTP_EXPORT_PAGE_LIMIT = 1000
_LOOPBACK_HOSTS = {"localhost", "ip6-localhost"}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _private_file(path, mode="wb"):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600), mode)


@dataclass(frozen=True)
class BundleResult:
    """A produced, not-yet-archived backup payload."""

    path: Path
    record_count: int
    kind: str
    vault_included: bool
    #: Conditions an operator has to decide on. While any is present, no older
    #: backup is pruned.
    warnings: tuple[str, ...] = ()


def _is_loopback(endpoint: str) -> bool:
    host = urllib.parse.urlparse(endpoint).hostname or ""
    if host in _LOOPBACK_HOSTS:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


async def _stored_width(sqlite_path: Path) -> int:
    """The vector width the store was created with; a store without one gets the default."""
    from mnemos.persistence.sqlite import SqliteBackend  # noqa: PLC0415 - optional backend
    from mnemos.persistence.stored_width import StoredVectorsError, stored_embedding_width  # noqa: PLC0415

    backend = SqliteBackend(sqlite_path, SimpleNamespace(database=SimpleNamespace(embedding_dim=None)))
    try:
        await backend.open_existing()
        return await stored_embedding_width(backend) or _DEFAULT_WIDTH
    except StoredVectorsError as exc:
        raise StyxError(f"{sqlite_path}: {exc}") from exc
    finally:
        await backend.close()


async def _produce_from_backend(config: StyxConfig, dest: Path) -> BundleResult:
    from mnemos.persistence.sqlite import (
        SchemaNotUpgradedError,  # noqa: PLC0415 - optional backend
        SqliteBackend,  # noqa: PLC0415 - optional backend
    )
    from mnemos.portability import charon  # noqa: PLC0415 - core dependency

    sqlite_path = config.sqlite_path
    if sqlite_path is None or not sqlite_path.exists():
        raise StyxConfigError(f"no MNEMOS store to export at {sqlite_path}")

    width = await _stored_width(sqlite_path)
    backend = SqliteBackend(sqlite_path, SimpleNamespace(database=SimpleNamespace(embedding_dim=width)))
    # Opened as it is: a backup never creates, upgrades or repairs its source.
    await backend.open_existing()
    try:
        try:
            await backend.require_current_schema()
        except SchemaNotUpgradedError as exc:
            raise StyxError(str(exc)) from exc
        manifest = await charon.export_bundle_from_backend(
            backend,
            dest,
            include_sidecars=True,
            # The two flags that make this a real backup rather than a
            # partial one. redact_vault=False is deliberate and is why the
            # artifact must never leave this host unencrypted.
            include_vault=True,
            redact_vault=False,
            include_archived=True,
            mode="full",
            include_history=True,
        )
    finally:
        await backend.close()

    if not manifest.get("vault_included"):
        raise StyxError(
            "the MIF export reported vault_included=False. This build of mnemos-core "
            "predates the include_vault capability, so the bundle is missing the "
            "vault namespace and is not a complete backup. Refusing to upload it."
        )
    _require_restorable(manifest)
    return BundleResult(
        path=dest,
        record_count=int(manifest.get("count", 0)),
        kind="mif-bundle",
        vault_included=True,
        warnings=_unbacked_warnings(int(manifest.get("archives_without_entry") or 0)),
    )


def _unbacked_warnings(count: int) -> tuple[str, ...]:
    if not count:
        return ()
    return (
        f"{count} archived memories have their text but no archive entry and cannot be unarchived; "
        "reconcile them (see docs/STYX.md)",
    )


#: Sidecars a complete backup carries, whatever they hold.
_REQUIRED_SIDECARS = ("memories", "kg_triples", "memory_versions", "memory_branches", "compression")


def _require_restorable(manifest: dict) -> None:
    """Refuse a bundle that a restore would refuse, before retention runs on it."""
    problems = []
    if manifest.get("vault_redacted") is not False:
        problems.append("the vault is redacted")
    if manifest.get("mode") != "full":
        problems.append(f"the export mode is {manifest.get('mode')!r}, not 'full'")
    sidecars = manifest.get("sidecars")
    sidecars = sidecars if isinstance(sidecars, dict) else {}
    missing = [name for name in _REQUIRED_SIDECARS if not isinstance(sidecars.get(name), dict)]
    if missing:
        problems.append(f"sidecars are missing: {', '.join(missing)}")
    cut = sorted(name for name, spec in sidecars.items() if isinstance(spec, dict) and spec.get("truncated"))
    if cut:
        problems.append(f"sidecars are truncated: {', '.join(cut)}")
    if manifest.get("archives_missing"):
        problems.append(f"{manifest['archives_missing']} archived memories have no archived text")
    if problems:
        raise StyxError("the MIF export is not a complete backup and is not uploaded: " + "; ".join(problems))


_UNCONFIRMED_VAULT = "The HTTP export did not confirm secret inclusion on every memory page."


def _produce_from_http(config: StyxConfig, dest: Path, *, allow_remote: bool = False) -> BundleResult:
    endpoint = config.http_endpoint or ""
    if not allow_remote and not _is_loopback(endpoint):
        raise StyxConfigError(
            f"STYX http source must point at this host's own service, got {endpoint!r}. "
            "STYX is per-host by design; pulling another instance over the network "
            "reintroduces the centralised-puller failure mode it avoids."
        )

    parts = urllib.parse.urlsplit(endpoint)
    query = dict(urllib.parse.parse_qsl(parts.query))
    memory_filters = query.keys() & {"category", "namespace", "owner_id"}
    filters = memory_filters | (query.keys() & {"deletion_log_from", "deletion_log_to", "deletion_log_cursor"})
    # include_secrets is the service-side equivalent of include_vault: the
    # documented root-only backup escape hatch. Without it the export silently
    # omits the vault namespace.
    # ``limit`` is a page size, not a corpus cap, on the streaming route.  The
    # server advances a (created,id) keyset cursor inside one repeatable-read
    # snapshot until it emits the completion marker.  Keep it explicit so this
    # client never inherits a changed route default. Page framing is
    # intentional: live Oracle validation completed about seven times faster
    # than one-line-per-record framing, while the validator below counts the
    # records inside every page instead of mistaking frames for records.
    query.update(
        {
            "stream": "true",
            "stream_records": "false",
            "limit": str(_HTTP_EXPORT_PAGE_LIMIT),
            "offset": "0",
            "include_sidecars": "true",
            "include_unattached_kg": "true",
            "include_secrets": "true",
            "mpf_version": "0.2",
        }
    )
    url = urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))

    request = urllib.request.Request(  # noqa: S310 - loopback/operator-configured endpoint
        url, headers={"Accept": "application/x-ndjson"}
    )
    if config.http_token:
        request.add_header("Authorization", f"Bearer {config.http_token}")

    dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = dest / "export.ndjson"
    try:
        with (
            urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect()).open(
                request, timeout=900
            ) as response,  # noqa: S310
            _private_file(payload) as handle,
        ):
            content_type = response.headers.get("Content-Type", "").lower()
            if "application/x-ndjson" not in content_type:
                raise StyxError(f"streaming export returned unexpected content type {content_type or '<missing>'!r}")
            while True:
                chunk = response.read(_STREAM_CHUNK)
                if not chunk:
                    break
                handle.write(chunk)
        found: list[str] = []
        record_count = _validate_http_export(payload, found)
        if filters:
            found.append("The HTTP endpoint limits the backup with " + ", ".join(sorted(filters)) + ".")
        # The wire artifact is an NDJSON sequence of page envelopes, not the
        # JSONL record format accepted by ``memory_import``. Materialize one
        # validated MPF envelope so an encrypted STYX artifact is directly
        # restorable after extraction instead of merely being a transport
        # capture that needs an undocumented conversion step.
        from mnemos.tools.export_stream import write_export

        mpf_payload = dest / "export.mpf.json"
        with payload.open("r", encoding="utf-8") as handle:
            written = write_export((json.loads(line) for line in handle if line.strip()), mpf_payload)
        if written != record_count:
            raise StyxError(
                f"materialized MPF record count does not match validated stream ({written} != {record_count})"
            )
        payload.unlink()
    except StyxError:
        payload.unlink(missing_ok=True)
        (dest / "export.mpf.json").unlink(missing_ok=True)
        raise
    except Exception as exc:
        payload.unlink(missing_ok=True)
        (dest / "export.mpf.json").unlink(missing_ok=True)
        raise StyxError(f"streaming export from {parts.path} failed: {exc}") from exc

    with _private_file(dest / "styx-source.json", "w") as handle:
        handle.write(
            json.dumps(
                {
                    "source": "http",
                    "endpoint": parts.path,
                    "records": record_count,
                    "page_size": _HTTP_EXPORT_PAGE_LIMIT,
                    "snapshot": "repeatable-read",
                },
                indent=2,
            )
        )
    return BundleResult(
        path=dest, record_count=record_count, kind="mpf-envelope",
        vault_included=not memory_filters and _UNCONFIRMED_VAULT not in found, warnings=tuple(found),
    )


def _validate_http_export(payload: Path, warnings: list[str] | None = None) -> int:
    """Return the protocol record count, rejecting any incomplete stream.

    NDJSON lines are protocol frames, not records: page framing can put up to
    ``limit`` records on one line, while per-record framing puts one on each.
    A clean transport EOF is not proof that the application completed.  The
    terminal marker is the snapshot's commit record and its declared count
    must equal the records that actually arrived.

    Duplicate-identity policy (the keyset-seam defect, where the server
    re-emits the last row(s) of a page as the first row(s) of the next):

    * a duplicate identity whose payload is byte-identical to the first
      occurrence is TOLERATED: logged as a WARNING naming the duplicated
      ids, and the returned count is the UNIQUE identity count, which is
      exactly what ``write_export`` materializes (it deduplicates by
      identity), so the two counts compare the same set;
    * a duplicate identity with a DIFFERENT payload still fails hard —
      that is corruption, not a pagination seam;
    * the completion marker must equal either the unique count (seam-guarded
      servers) or the received wire count (deployed servers count every
      frame they send, duplicates included). See
      :func:`mnemos.tools.export_stream.completion_count_matches`.

    The 2026-11-01..03 PYTHIA failures (``28415 != 28418``) were this
    function returning the WIRE count while ``write_export`` returned the
    unique count: two counters over different sets, not a snapshot race.
    """
    record_count = 0
    completed = False
    unique_count = 0
    unbacked = 0
    vault_confirmed = True
    saw_memory_page = False
    # T-010: the seen-identity set lives in a disk-backed SQLite spool, not
    # in a caller-side dict, so peak RAM stays flat however large the corpus
    # grows. Fixed working-set budget: 16MB (see tests/test_streaming_export.py
    # _VALIDATOR_PEAK_BUDGET_BYTES).
    import hashlib as _hashlib
    import sqlite3 as _sqlite3
    import tempfile as _tempfile

    from mnemos.domain.portability.archives import holds_only_placeholder, read_archive  # noqa: PLC0415
    from mnemos.domain.portability.record_validation import validate_memory_fields, validate_memory_payload  # noqa: PLC0415
    from mnemos.domain.portability.version_topology import exported_head_matches, main_history_heads  # noqa: PLC0415

    duplicates: list[str] = []
    duplicates_seen_count = 0
    duplicate_sample_limit = 20
    # Spool lifecycle is context-managed, not manual: both the
    # TemporaryDirectory and the SQLite handle close deterministically on
    # every exit path (StyxError, UnicodeDecodeError, sqlite3.Error, or any
    # unexpected exception), in close-then-remove order. Nothing here is a
    # persistence write through the ABC — the spool is a private validator
    # scratch file, not a store backend.
    with _tempfile.TemporaryDirectory(prefix=".mnemos-styx-validate-", dir=str(payload.parent)) as spool_name:
        with _sqlite3.connect(str(Path(spool_name) / "spool.db")) as spool:
            # Separate batch counters for the two logical streams so commit
            # frequency stays predictable regardless of duplicate density.
            # Commits happen every `commit_batch` uncommitted rows per
            # stream — the journal never grows with corpus size — and each
            # flush one commit for both tables, resetting both counters.
            # _sqlite3.Error from a failed flush propagates to the handler
            # below, so in-memory counters and spool state never diverge.
            commit_batch = 1000
            pending_seen = 0
            pending_dups = 0

            def _flush() -> None:
                nonlocal pending_seen, pending_dups
                spool.commit()
                pending_seen = pending_dups = 0

            try:
                spool.execute("CREATE TABLE seen (identity TEXT PRIMARY KEY, digest TEXT, memory TEXT)")
                spool.execute("CREATE TABLE dup_seen (identity TEXT PRIMARY KEY)")
                spool.execute("CREATE TABLE main_heads (identity TEXT PRIMARY KEY, version_num INTEGER, entry TEXT)")
                with payload.open("r", encoding="utf-8") as handle:
                    for line_number, line in enumerate(handle, start=1):
                        if not line.strip():
                            continue
                        if completed:
                            raise StyxError("streaming export sent data after its completion marker")
                        try:
                            frame = json.loads(line)
                        except json.JSONDecodeError as exc:
                            raise StyxError(f"streaming export contains invalid NDJSON at line {line_number}") from exc
                        if not isinstance(frame, dict):
                            raise StyxError(f"streaming export frame {line_number} is not an object")
                        if frame.get("export_complete") is True:
                            declared = frame.get("record_count")
                            if isinstance(declared, bool) or not isinstance(declared, int) or declared < 0:
                                raise StyxError("streaming export completion marker has an invalid record_count")
                            if frame.get("records") not in (None, []):
                                raise StyxError("streaming export completion marker also contains records")
                            if not completion_count_matches(declared, unique=unique_count, wire=record_count):
                                raise StyxError(
                                    "streaming export completion count does not match unique "
                                    f"record identities or received records ({declared} vs "
                                    f"{unique_count} unique / {record_count} received)"
                                )
                            if duplicates_seen_count:
                                logger.warning(
                                    "streaming export contained %d byte-identical duplicate "
                                    "record(s) at page boundaries; counted unique identities. "
                                    "duplicated ids: %s",
                                    duplicates_seen_count,
                                    ", ".join(duplicates) + (" …" if duplicates_seen_count > len(duplicates) else ""),
                                )
                            for identity, memory, head in spool.execute(
                                "SELECT seen.identity, seen.memory, main_heads.entry "
                                "FROM seen JOIN main_heads USING (identity) WHERE seen.memory IS NOT NULL"
                            ):
                                head = json.loads(head)
                                if head.get("main_head_omitted") is not True and not exported_head_matches(
                                    json.loads(memory), head
                                ):
                                    raise StyxError(f"streaming export main head differs from memory {identity!r}")
                            completed = True
                            continue
                        records = frame.get("records")
                        if not isinstance(records, list):
                            raise StyxError(f"streaming export frame {line_number} has no records array")
                        # Later deletion-log pages carry only records=[] and deletion_log.
                        if records or "mpf_version" in frame or "deletion_log" not in frame or not saw_memory_page:
                            saw_memory_page = True
                            if frame.get("includes_secrets") is not True:
                                vault_confirmed = False
                        versions = frame.get("memory_versions")
                        if versions is not None:
                            if not isinstance(versions, list) or not all(
                                isinstance(row, dict) and isinstance(row.get("content"), str) for row in versions
                            ):
                                raise StyxError(f"streaming export frame {line_number} has invalid memory history")
                            spool.executemany(
                                "INSERT INTO main_heads VALUES (?, ?, ?) ON CONFLICT(identity) DO UPDATE SET "
                                "version_num = excluded.version_num, entry = excluded.entry "
                                "WHERE main_heads.version_num < excluded.version_num",
                                (
                                    (mid, head["version_num"], json.dumps(head))
                                    for mid, head in main_history_heads(versions, "record_id").items()
                                ),
                            )
                        record_count += len(records)
                        for entry in records:
                            if not isinstance(entry, dict):
                                raise StyxError(f"streaming export frame {line_number} has a non-object record")
                            identity = entry.get("id")
                            if not isinstance(identity, str) or not identity:
                                raise StyxError(
                                    f"streaming export frame {line_number} has a record without an identity"
                                )
                            is_memory = entry.get("kind") == "memory"
                            payload_value = entry.get("payload")
                            body = payload_value if isinstance(payload_value, dict) else {}
                            if holds_only_placeholder(body, identity) and not body.get("archive"):
                                raise StyxError(
                                    f"streaming export carries archived record {identity!r} without its "
                                    "archived text; the export is not a complete backup"
                                )
                            try:
                                if is_memory:
                                    validate_memory_payload(entry.get("payload_version"), payload_value)
                                    validate_memory_fields(body, native_restore=True)
                                else:
                                    read_archive(body)
                            except ValueError as exc:
                                raise StyxError(
                                    f"streaming export record {identity!r}: {exc}; "
                                    "a restore would refuse it, so it is not a complete backup"
                                ) from exc
                            serialized = json.dumps(entry, sort_keys=True, ensure_ascii=False)
                            digest = _hashlib.sha256(serialized.encode("utf-8")).hexdigest()
                            prior = spool.execute("SELECT digest FROM seen WHERE identity=?", (identity,)).fetchone()
                            if prior is None:
                                spool.execute(
                                    "INSERT INTO seen VALUES (?,?,?)",
                                    (identity, digest, json.dumps(body) if is_memory else None),
                                )
                                pending_seen += 1
                                if pending_seen >= commit_batch:
                                    _flush()
                                unique_count += 1
                                unbacked += bool(body.get("archived_at")) and not body.get("archive")
                            elif prior[0] != digest:
                                raise StyxError(
                                    f"streaming export re-emitted record {identity!r} with a "
                                    "DIFFERENT payload (first at line unknown, again at line "
                                    f"{line_number}); refusing to back up a divergent stream"
                                )
                            else:
                                # Byte-identical page-seam repeat: every repeat
                                # sighting counts toward the WARNING total, while
                                # the spool table keeps the distinct-id sample
                                # bounded — dedupe state lives on disk, not RAM.
                                # INSERT OR IGNORE is a single round-trip: a
                                # repeat sighting that changes nothing reports
                                # no change, which tells us this id is already
                                # sampled without a second query.
                                cursor = spool.execute("INSERT OR IGNORE INTO dup_seen VALUES (?)", (identity,))
                                duplicates_seen_count += 1
                                if cursor.rowcount:
                                    pending_dups += 1
                                    if pending_dups >= commit_batch:
                                        _flush()
                                    if len(duplicates) < duplicate_sample_limit:
                                        duplicates.append(identity)
            except UnicodeDecodeError as exc:
                raise StyxError("streaming export is not valid UTF-8 NDJSON") from exc
            except _sqlite3.Error as exc:
                raise StyxError(f"streaming export validation spool failed: {exc}") from exc
    if not completed:
        raise StyxError("streaming export ended before its completion marker")
    if warnings is not None:
        if not saw_memory_page or not vault_confirmed:
            warnings.append(_UNCONFIRMED_VAULT)
        warnings.extend(_unbacked_warnings(unbacked))
    return unique_count


async def produce_bundle(config: StyxConfig, dest: Path, *, allow_remote_http: bool = False) -> BundleResult:
    """Produce the backup payload for this host under ``dest``."""
    if config.source_mode == SOURCE_BACKEND:
        return await _produce_from_backend(config, dest)
    if config.source_mode == SOURCE_HTTP:
        return _produce_from_http(config, dest, allow_remote=allow_remote_http)
    raise StyxConfigError(f"unknown source mode {config.source_mode!r}")


def archive_bundle(bundle_dir: Path, archive_path: Path) -> Path:
    """Tar+gzip ``bundle_dir`` into ``archive_path``.

    Paths are stored relative to the bundle root so an operator can unpack
    the restored tree anywhere, and entries are sorted so two exports of an
    unchanged corpus differ only by their gzip timestamp rather than by
    filesystem iteration order.
    """
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    members = sorted(bundle_dir.rglob("*"), key=lambda p: str(p.relative_to(bundle_dir)))
    with _private_file(archive_path) as handle, tarfile.open(fileobj=handle, mode="w:gz") as tar:
        for member in members:
            tar.add(member, arcname=str(member.relative_to(bundle_dir)), recursive=False)
    if not archive_path.exists() or archive_path.stat().st_size == 0:
        raise StyxError(f"archiving produced no output at {archive_path}")
    return archive_path
