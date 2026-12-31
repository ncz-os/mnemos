"""Document import utilities using Docling for intelligent content extraction."""

import asyncio
import hashlib
import importlib.util
import json
import logging
import re
from datetime import datetime, timezone
from io import BytesIO
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from fastapi.responses import JSONResponse

# Checking the top-level package spec avoids importing Docling's document/ML
# dependency graph on every API startup.  The concrete classes are loaded by
# ``_load_docling`` when a document is parsed.
try:
    DOCLING_AVAILABLE = importlib.util.find_spec("docling") is not None
except (ImportError, ValueError):
    # ValueError is possible when an embedding application has installed a
    # synthetic ``docling`` module without a module spec.
    DOCLING_AVAILABLE = False
DocumentStream = None
DocumentConverter = None


def _load_docling() -> None:
    """Load Docling classes on first use, keeping normal API startup light."""
    global DocumentStream, DocumentConverter
    if DocumentStream is None:
        from docling.datamodel.base_models import DocumentStream as _DocumentStream

        DocumentStream = _DocumentStream
    if DocumentConverter is None:
        from docling.document_converter import DocumentConverter as _DocumentConverter

        DocumentConverter = _DocumentConverter


def _docling_max_concurrency() -> int:
    """Return the configurable process-wide conversion concurrency bound.

    Conversion previously ran synchronously on the event loop, which
    effectively serialized requests.  A default of one preserves that memory
    and throughput behavior while allowing unrelated async requests to run.
    """
    return _positive_int(runtime_env_value("MNEMOS_DOCLING_MAX_CONCURRENCY")) or 1


import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.memory_mutations import _assert_no_active_deletion
from mnemos.api.persistence_helpers import backend_or_503, require_write_allowed
from mnemos.api.read_policy import _redacted_for_webhook, _validate_permission_mode
from mnemos.core.config import get_settings, runtime_env_value
from mnemos.core.ids import new_memory_id
from mnemos.persistence.pool import is_infrastructure_error
from mnemos.domain.document_repo import (
    DocumentChunkSoftDeletedConflictError,
    DocumentRepository,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/documents", tags=["document-import"])
_document_repo = DocumentRepository()

_PROJECT_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")
_DEFAULT_DOCUMENT_IMPORT_MAX_BYTES = 5 * 1024 * 1024
_UPLOAD_READ_CHUNK_BYTES = 1024 * 1024
_ARCHIVE_SNAPSHOT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "datapool_backups",
        re.compile(r"(?m)^\[[^\]\n]+\]\s+/mnt/datapool/backups/"),
    ),
    (
        "claude_plugin_cache",
        re.compile(r"(?m)^\[[^\]\n]+\]\s+/Users/[^/\n]+/\.claude/plugins/cache/"),
    ),
    (
        "home_backups",
        re.compile(r"(?m)^\[[^\]\n]+\]\s+/home/[^/\n]+/backups/"),
    ),
)


def _validate_project_tag(project_tag: str) -> str:
    value = (project_tag or "").strip()
    if not value:
        raise HTTPException(status_code=422, detail="project_tag is required")
    if not _PROJECT_TAG_RE.fullmatch(value):
        raise HTTPException(
            status_code=422,
            detail="project_tag must be a non-empty token using letters, digits, '.', '_' or '-'",
        )
    return value


def _positive_int(raw: Any) -> int | None:
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


_docling_conversion_semaphore = asyncio.Semaphore(_docling_max_concurrency())


async def _convert_document_off_loop(
    importer: Any,
    content: bytes,
    filename: str,
) -> Tuple[str, Dict[str, Any], List[Dict[str, Any]]]:
    """Wait for admission on the event loop and run the parse in a thread."""
    semaphore = _docling_conversion_semaphore
    await semaphore.acquire()
    try:
        task = asyncio.create_task(asyncio.to_thread(importer.parse_document, content, filename))
    except BaseException:
        semaphore.release()
        raise

    def release_slot(completed: asyncio.Task) -> None:
        semaphore.release()
        # Retrieve exceptions even if the request was cancelled during parsing.
        if not completed.cancelled():
            completed.exception()

    task.add_done_callback(release_slot)
    # A cancelled request cannot stop a synchronous parse; retain its slot
    # until the worker finishes.
    return await asyncio.shield(task)


def _document_import_max_bytes() -> int:
    env_limit = _positive_int(runtime_env_value("MNEMOS_DOCUMENT_IMPORT_MAX_BYTES"))
    if env_limit is not None:
        return env_limit
    try:
        configured = _positive_int(get_settings().server.max_body_bytes)
    except Exception:
        configured = None
    return configured or _DEFAULT_DOCUMENT_IMPORT_MAX_BYTES


async def _read_upload_file_capped(file: UploadFile) -> bytes:
    max_bytes = _document_import_max_bytes()
    content = bytearray()
    while True:
        chunk = await file.read(_UPLOAD_READ_CHUNK_BYTES)
        if not chunk:
            return bytes(content)
        content.extend(chunk)
        if len(content) > max_bytes:
            raise HTTPException(
                status_code=413,
                detail=(
                    f"document import file exceeds {max_bytes} bytes; "
                    "set MNEMOS_DOCUMENT_IMPORT_MAX_BYTES to raise the limit"
                ),
            )


def _archive_snapshot_reason(*values: str | None) -> str | None:
    text = "\n".join(value for value in values if value)
    for name, pattern in _ARCHIVE_SNAPSHOT_PATTERNS:
        if pattern.search(text):
            return name
    return None


class DoclingImporter:
    """Handles document parsing and memory extraction via Docling."""

    def __init__(self, converter: Optional[Any] = None):
        if not DOCLING_AVAILABLE and converter is None:
            raise ImportError("Docling not installed. Install with: pip install 'mnemos-core[docling]'")
        self.converter = converter

    def parse_document(self, file_content: bytes, filename: str) -> Tuple[str, Dict[str, Any], List[Dict[str, Any]]]:
        """Parse document and extract content, metadata, and chunks.

        Returns:
            (full_text, metadata, chunks) where chunks are memory-sized segments
        """
        converter = self.converter
        if converter is None:
            _load_docling()
            converter = DocumentConverter()
        try:
            # Parse document with Docling. DocumentConverter has no
            # convert_bytes() method (never did - not in docling's public
            # API); convert() takes a DocumentStream wrapping the bytes, and
            # infers the format from the stream's name.
            doc = converter.convert(DocumentStream(name=filename, stream=BytesIO(file_content)))

            # Extract full text
            full_text = doc.document.export_to_markdown()

            # Extract metadata
            metadata = {
                "source_file": filename,
                "source_type": self._get_document_type(filename),
                "parsed_at": datetime.now(timezone.utc).isoformat(),
                "page_count": len(doc.pages) if hasattr(doc, "pages") else None,
            }

            # Create memory chunks (split by semantic boundaries)
            chunks = self._chunk_content(full_text, metadata, doc)

            logger.info(
                f"[DOCLING] Parsed {filename}: {len(full_text)} chars, "
                f"{len(chunks)} chunks, {metadata.get('page_count', '?')} pages"
            )

            return full_text, metadata, chunks

        except Exception as e:
            logger.error(f"[DOCLING] Parse error for {filename}: {e}", exc_info=True)
            raise HTTPException(status_code=400, detail=f"Document parsing failed: {str(e)}")

    def _guess_format(self, filename: str) -> str:
        """Guess document format from filename."""
        ext = filename.lower().split(".")[-1] if "." in filename else ""
        format_map = {
            "pdf": "pdf",
            "docx": "docx",
            "doc": "docx",
            "pptx": "pptx",
            "ppt": "pptx",
            "xlsx": "xlsx",
            "xls": "xlsx",
            "txt": "txt",
            "md": "md",
            "html": "html",
        }
        return format_map.get(ext, "auto")

    def _get_document_type(self, filename: str) -> str:
        """Extract document type from filename."""
        ext = filename.lower().split(".")[-1] if "." in filename else "unknown"
        type_map = {
            "pdf": "PDF",
            "docx": "Word Document",
            "doc": "Word Document",
            "pptx": "PowerPoint",
            "ppt": "PowerPoint",
            "xlsx": "Excel Spreadsheet",
            "xls": "Excel Spreadsheet",
            "txt": "Text File",
            "md": "Markdown",
            "html": "HTML",
        }
        return type_map.get(ext, "Unknown")

    def _chunk_content(
        self,
        text: str,
        metadata: Dict[str, Any],
        doc: Any,
    ) -> List[Dict[str, Any]]:
        """Split document content into memory-sized chunks with semantic awareness."""
        chunks = []
        target_chunk_size = 1500  # ~500 tokens, typical memory unit

        # Try to use document structure if available
        sections = self._extract_sections(text, doc)

        current_chunk = ""
        current_metadata = metadata.copy()
        chunk_num = 0

        for section_title, section_text in sections:
            if len(current_chunk) + len(section_text) > target_chunk_size:
                if current_chunk:
                    chunks.append(
                        {
                            "chunk_num": chunk_num,
                            "title": section_title or current_metadata.get("chunk_title", ""),
                            "content": current_chunk.strip(),
                            "metadata": {**current_metadata, "chunk_num": chunk_num},
                        }
                    )
                    chunk_num += 1
                current_chunk = section_text
            else:
                current_chunk += f"\n{section_text}" if current_chunk else section_text

        # Final chunk
        if current_chunk:
            chunks.append(
                {
                    "chunk_num": chunk_num,
                    "title": sections[-1][0] if sections else "Content",
                    "content": current_chunk.strip(),
                    "metadata": {**current_metadata, "chunk_num": chunk_num},
                }
            )

        return chunks

    def _extract_sections(
        self,
        text: str,
        doc: Any,
    ) -> List[Tuple[str, str]]:
        """Extract hierarchical sections from document for better chunking."""
        sections = []

        # Simple heuristic: split by markdown headings
        lines = text.split("\n")
        current_section = ""
        current_title = ""

        for line in lines:
            if line.startswith("#"):
                if current_section:
                    sections.append((current_title, current_section))
                current_title = line.lstrip("#").strip()
                current_section = ""
            else:
                current_section += f"{line}\n"

        if current_section:
            sections.append((current_title, current_section))

        return sections if sections else [("", text)]


async def import_memories_from_document(
    file: UploadFile,
    category: str = Form("documents"),
    subcategory: Optional[str] = Form(None),
    permission_mode: Optional[int] = Form(None),
    project_tag: str = Form(...),
    allow_archive_snapshot: bool = Form(False),
    user: UserContext = Depends(get_current_user),
    *,
    route_label: str = "POST /v1/documents/import",
) -> Tuple[Dict[str, Any], int]:
    """Import document into MNEMOS as memory records.

    Creates one memory per document chunk with automatic metadata extraction.
    Requires docling extra: pip install 'mnemos-core[docling]'

    Returns ``(payload, status_code)`` where ``status_code`` is:
      * 200 — every chunk committed.
      * 207 — partial: some committed, some rolled back. ``errors``
        list itemises the failed chunks.
      * 502 — total: zero chunks committed (content failures only).
      * 503 — infrastructure failure (asyncpg connection family,
        asyncio.TimeoutError) at acquire time or mid-loop. Payload
        preserves ``memory_ids`` for chunks that committed before
        the failure. ``unconfirmed_memory_ids`` (when present)
        names chunk IDs whose INSERT was accepted but commit-ack
        was lost — see the ``unconfirmed_memory_ids`` block below
        for the operator-honest retry contract.

    A SINGLE ``GET /v1/memories/{id}`` read is NOT a safe rollback
    oracle for ``unconfirmed_memory_ids`` taken in isolation —
    Postgres MVCC can show 404 while the original transaction is
    still resolving. Round-68 shipped the stable-chunk-identity
    primitive (``import_chunk_key`` + UNIQUE + ``ON CONFLICT
    DO UPDATE RETURNING id``), so a client retry of the same
    file is safe regardless of the read outcome: the conflict
    path returns the canonical id and no duplicate row is
    created. ``unconfirmed_memory_ids`` is therefore now a hint
    for clients that want to query immediately, not the only
    safe-retry primitive.

    Returning a tuple instead of a Response keeps the helper
    sharable between the single-file ``/import`` route (which
    wraps in JSONResponse) and the multi-file ``/batch-import``
    route (which appends ``{**payload, "status_code": ...}`` per
    file). Codex round-2 of round-47 caught that the previous
    JSONResponse return leaked Response internals into the batch
    response shape.

    ``route_label`` is kept for stable operator-facing wording in
    retry/infrastructure payloads, but persistence now goes through
    ``PersistenceBackend`` instead of a Postgres-only pool.
    """
    perm_mode = _validate_permission_mode(permission_mode, default=600)
    project_tag_value = _validate_project_tag(project_tag)

    # Backend check FIRST so missing lifecycle state still surfaces before
    # parsing. The chunk writes below go through ``PersistenceBackend`` rather
    # than a Postgres-only asyncpg pool.
    backend = backend_or_503()

    if not DOCLING_AVAILABLE:
        raise HTTPException(
            status_code=501, detail="Docling not installed. Install with: pip install 'mnemos-core[docling]'"
        )

    # Read file through the same size policy used by normal request bodies.
    content = await _read_upload_file_capped(file)
    if not content:
        raise HTTPException(status_code=400, detail="Empty file")

    # Docling conversion is synchronous and can hold a large parsed document
    # graph. Run it off the event loop and retain the prior effective
    # process-wide concurrency of one by default. Operators with measured
    # headroom can raise MNEMOS_DOCLING_MAX_CONCURRENCY.
    try:
        importer = DoclingImporter()
    except ImportError as exc:
        # A broken/partial optional installation can have a top-level package
        # spec while one of Docling's concrete modules is unavailable.
        raise HTTPException(
            status_code=501,
            detail="Docling not installed. Install with: pip install 'mnemos-core[docling]'",
        ) from exc
    try:
        full_text, doc_metadata, chunks = await _convert_document_off_loop(
            importer,
            content,
            file.filename or "document",
        )
    except ImportError as exc:
        raise HTTPException(
            status_code=501,
            detail="Docling not installed. Install with: pip install 'mnemos-core[docling]'",
        ) from exc
    archive_reason = _archive_snapshot_reason(
        file.filename,
        full_text,
        *(chunk.get("content") for chunk in chunks),
    )
    if archive_reason and not allow_archive_snapshot:
        raise HTTPException(
            status_code=422,
            detail=(
                "document import looks like a historical archive snapshot; "
                "pass --allow-archive-snapshot only when intentionally importing it"
            ),
        )
    doc_metadata = {
        **doc_metadata,
        "project_tag": project_tag_value,
        "import_source": "doc-import",
    }
    if archive_reason and allow_archive_snapshot:
        doc_metadata.update(
            {
                "archive_override_at": datetime.now(timezone.utc).isoformat(),
                "archive_override_reason": archive_reason,
            }
        )

    # CF-09 GDPR fence (MN-05): the single memory create refuses (409) to
    # write onto a scope whose deletion request is inside the grace window.
    # This route wrote one memory per document chunk without that probe, so a
    # document imported mid-deletion repopulated the scope with rows the sweep
    # cannot see (``deleted_at IS NULL``) and the hard delete skips -- ghost
    # rows surviving a request recorded as ``hard_deleted``. Refuse the WHOLE
    # document before the first chunk is written, with the same 409 the single
    # create returns; a per-chunk error list would report a successful import
    # of nothing. Chunks are written under the caller's own scope (this route
    # has no preserve_owner mode), so that pair is what gets probed. Root
    # keeps the documented tombstone-injection bypass.
    if user.role != "root":
        await _assert_no_active_deletion(
            backend,
            owner_id=user.user_id,
            namespace=user.namespace,
        )

    # Create memories from chunks. Match the canonical /v1/memories create
    # path exactly: timestamped `mem_...` id, populate verbatim_content +
    # quality_rating + permission_mode, and fire `memory.created` webhooks +
    # search-cache invalidation so document-imported memories behave like
    # any other for downstream subscribers and search consumers. The
    # AFTER INSERT trigger writes memory_versions v1 automatically.
    memory_ids = []
    errors = []
    # Webhook delivery_ids accumulated INSIDE the per-chunk
    # transactions; the post-commit loop below schedules send
    # tasks for each. This is the transactional-outbox pattern:
    # the webhook_deliveries row is atomic with the memory INSERT
    # (so a failure rolls back BOTH and we don't get
    # phantom-event-without-data or vice versa), then the send
    # task is dispatched only after commit so a failed-to-fire
    # send doesn't lose the event — the durable outbox row stays
    # 'pending' for the worker to pick up. Closes
    # corpus-review-2026-04-29 #2 for this route.
    pending_delivery_ids: list[str] = []

    # Infrastructure errors (asyncio.TimeoutError + asyncpg
    # connection family) at acquire time OR mid-loop AFTER one or
    # more chunks have committed must surface as 503 WITHOUT
    # discarding the committed-chunks payload. Codex round-3 of
    # round-62 caught that the round-63 form raised a bare
    # HTTPException(503) on infra failure, which the batch
    # endpoint's ``except HTTPException`` path then re-shaped into
    # a per-file entry with ``memories_created=0`` and no
    # ``memory_ids`` — the body lied about work that had already
    # been committed, so a retry-aware client could re-import the
    # same chunks (memory IDs from ``new_memory_id()`` are
    # non-deterministic). Returning ``(payload, 503)`` instead
    # preserves the committed memory_ids in the response body so
    # operators can reconcile partial commits.
    #
    # ``pool_manager.acquire()`` returns an async context manager;
    # the connection acquire happens at ``__aenter__`` time, so the
    # try/except wraps the ``async with`` block, NOT the
    # ``acquire()`` call itself.
    infra_failure: Optional[Exception] = None
    # Commit-ambiguous IDs: the chunk's INSERT statement was
    # accepted by the server but ``conn.transaction().__aexit__``
    # raised an infra-class error before / during commit-ack. The
    # row may or may not exist on disk; the only honest answer is
    # to surface the ID to the client so it can query
    # ``GET /v1/memories/{id}`` (or any read endpoint) and
    # reconcile before retrying. Codex round-4 of round-62 caught
    # that the previous shape lost commit-ambiguous IDs entirely,
    # forcing retry-aware clients to risk duplicate imports.
    #
    # Round-68 closes the safe-retry loop with the
    # ``import_chunk_key`` primitive (migrations_v4_2_document
    # _import_chunk_idempotency.sql): each chunk gets a stable
    # sha256-derived key from
    # ``(owner_id, namespace, source_file, chunk_num)`` and the
    # INSERT uses ``ON CONFLICT (import_chunk_key) DO UPDATE ...
    # RETURNING id``. A retry of the same chunk hits the existing
    # row, returns its canonical id via RETURNING, and creates no
    # duplicate. ``unconfirmed_memory_ids`` is still surfaced for
    # operators on deployments that haven't applied the migration
    # yet (or for clients that want to track in-flight IDs
    # explicitly), but with the migration in place the retry path
    # itself is safe.
    unconfirmed_memory_ids: list[str] = []

    def _chunk_key_v70(chunk_num: int, content: str) -> str:
        """Round-70 chunk-key shape (PRE-permission_mode/category).

        Kept as a legacy-resolution helper for round-72. After an
        alpha upgrade from round-70 to round-71+, rows written
        with this key shape are still in the database under a
        chunk_key that the v71 derivation will not match. The
        round-72 path detects them and migrates them to the
        current key shape before the INSERT-with-ON-CONFLICT
        runs, so retry-aware clients don't get duplicate rows on
        the FIRST post-upgrade retry.

        Codex review-10 of round-71 caught this upgrade-path
        regression — the new key shape is correct but the legacy
        rows wouldn't match it.
        """
        content_digest = hashlib.sha256((content or "").encode("utf-8")).hexdigest()
        return hashlib.sha256(
            (
                (user.user_id or "")
                + "\x00"
                + (user.namespace or "")
                + "\x00"
                + (file.filename or "")
                + "\x00"
                + str(chunk_num)
                + "\x00"
                + content_digest
            ).encode("utf-8")
        ).hexdigest()

    def _chunk_key(chunk_num: int, content: str) -> str:
        """Stable per-document-revision chunk identity for ON CONFLICT.

        Components: ``owner_id`` + ``namespace`` + ``filename`` +
        ``chunk_num`` + ``sha256(content)`` + ``permission_mode``
        + ``category`` + ``subcategory`` + ``project_tag``. The content digest binds
        the key to a specific document revision; the
        permission_mode + category + subcategory triple binds the
        key to the exact ACL/categorization the caller asked for.

        Codex review-8 of round-68 caught that omitting the
        content digest let revised same-name files silently
        return stale rows; codex review-9 of round-70 caught that
        omitting permission_mode let a user re-import the same
        bytes under a tighter permission_mode (e.g. 644 → 600)
        and silently keep the OLD permissive ACL — a privacy
        downgrade hidden behind a "memory created" response.
        Including all semantically-significant import parameters
        in the key makes truly-identical retries match (correct
        dedup) and any change to content / ACL / categorization
        creates a new row.

        sha256 with NUL separators avoids splice ambiguity on
        filenames containing characters that might appear in
        the other components (e.g. ``:`` in user_id, ``/`` in
        source_file). The key is opaque to the rest of the
        system; only the document_import surface writes or reads
        it, gated by the unique index from migrations
        _v4_2_document_import_chunk_idempotency.sql.
        """
        content_digest = hashlib.sha256((content or "").encode("utf-8")).hexdigest()
        return hashlib.sha256(
            (
                (user.user_id or "")
                + "\x00"
                + (user.namespace or "")
                + "\x00"
                + (file.filename or "")
                + "\x00"
                + str(chunk_num)
                + "\x00"
                + content_digest
                + "\x00"
                + str(perm_mode)
                + "\x00"
                + (category or "")
                + "\x00"
                + (subcategory or "")
                + "\x00"
                + project_tag_value
            ).encode("utf-8")
        ).hexdigest()

    try:
        for chunk in chunks:
            chunk_delivery_ids: list[str] = []
            memory_id = new_memory_id()
            in_flight_id: str | None = None
            try:
                chunk_metadata = {
                    **doc_metadata,
                    **chunk["metadata"],
                    "chunk_title": chunk["title"],
                    "project_tag": project_tag_value,
                    "import_source": "doc-import",
                }

                chunk_key = _chunk_key(chunk["chunk_num"], chunk["content"])
                chunk_key_legacy_v70 = _chunk_key_v70(chunk["chunk_num"], chunk["content"])
                async with backend.transactional() as tx:
                    imported = await _document_repo.import_chunk(
                        backend,
                        tx,
                        memory_id=memory_id,
                        content=chunk["content"],
                        category=category,
                        subcategory=subcategory,
                        metadata_json=json.dumps(chunk_metadata),
                        owner_id=user.user_id,
                        namespace=user.namespace,
                        permission_mode=perm_mode,
                        chunk_key=chunk_key,
                        legacy_chunk_key=chunk_key_legacy_v70,
                        check_deletion_scope=user.role != "root",
                    )
                    canonical_id = imported.memory_id
                    in_flight_id = canonical_id
                    if imported.emit_created_event and getattr(backend, "supports_webhooks", True):
                        # F2 (2026-11-06): describe the row AS STORED. import_chunk
                        # classified the chunk -- vaulting it when it carries a
                        # credential and recording secret spans in metadata -- so
                        # the outbound payload must use that stored metadata to
                        # mask content and report the post-classification
                        # namespace. Sending chunk["content"] / user.namespace
                        # leaked raw credentials and the pre-vault namespace to an
                        # external HTTP endpoint (MN-02 / CF-05, SEC F2.4).
                        # Trust the stored value only: import_chunk always
                        # returns the post-classification namespace for a
                        # chunk that emits this event (a vaulted chunk is
                        # "vault"), so falling back to user.namespace here
                        # would reintroduce the leak. Fail closed -- skip the
                        # webhook rather than publish the pre-vault namespace.
                        # The chunk is already committed, so raising would
                        # discard a successful import over a delivery-time
                        # fault.
                        stored_namespace = imported.namespace
                        if not stored_namespace:
                            # Blank counts as missing: the classifier preserves
                            # a blank namespace faithfully, and "blank as
                            # stored" is not permission to backfill the
                            # caller's own namespace.
                            logger.error(
                                "[DOCLING] import_chunk returned no "
                                "post-classification namespace for chunk %s; "
                                "suppressing memory.created webhook rather "
                                "than leaking the raw user namespace",
                                chunk["chunk_num"],
                            )
                            chunk_delivery_ids = []
                        else:
                            intents = await backend.webhooks.dispatch_event(
                                tx,
                                "memory.created",
                                {
                                    "memory_id": canonical_id,
                                    "category": category,
                                    "subcategory": subcategory,
                                    "content": _redacted_for_webhook(chunk["content"], imported.metadata),
                                    "owner_id": user.user_id,
                                    "namespace": stored_namespace,
                                    "source": "document_import",
                                },
                                owner_id=user.user_id,
                                namespace=stored_namespace,
                            )
                            chunk_delivery_ids = [intent.delivery_id for intent in intents]
                    elif imported.emit_created_event:
                        chunk_delivery_ids = []
                    else:
                        logger.debug(
                            f"[DOCLING] Resolved legacy v70 chunk_key "
                            f"to canonical {canonical_id} "
                            f"(chunk={chunk['chunk_num']})"
                        )

                # transaction context exited cleanly → commit confirmed.
                memory_ids.append(canonical_id)
                pending_delivery_ids.extend(str(did) for did in chunk_delivery_ids)
                logger.debug(
                    f"[DOCLING] Created memory {canonical_id} "
                    f"(chunk_key={chunk_key[:12]}... idem-conflict={canonical_id != memory_id}) "
                    f"from chunk {chunk['chunk_num']}"
                )

            except Exception as chunk_err:
                # Infra-class errors mid-chunk (e.g., connection drop or a
                # transaction commit-ack timeout) escape the per-chunk catch so
                # the outer handler returns ``(payload, 503)`` with committed
                # chunks preserved.
                if is_infrastructure_error(chunk_err):
                    if in_flight_id is not None:
                        unconfirmed_memory_ids.append(in_flight_id)
                    raise
                if isinstance(chunk_err, DocumentChunkSoftDeletedConflictError):
                    logger.info(
                        "[DOCLING] Soft-deleted chunk conflict for chunk %s: %s",
                        chunk["chunk_num"],
                        chunk_err,
                    )
                else:
                    logger.error(
                        f"[DOCLING] Failed to create memory for chunk {chunk['chunk_num']}: {chunk_err}",
                        exc_info=True,
                    )
                reason = chunk_err.detail if isinstance(chunk_err, HTTPException) else chunk_err
                errors.append({"chunk": chunk["chunk_num"], "error": str(reason)})
    except HTTPException:
        # Already shaped — don't re-wrap.
        raise
    except Exception as acquire_err:
        if is_infrastructure_error(acquire_err):
            # Capture for post-loop processing — return a
            # 503-shaped payload that preserves committed chunks.
            infra_failure = acquire_err
            errors.append(
                {
                    "chunk": None,
                    "error": f"infrastructure error: {acquire_err}",
                }
            )
        else:
            raise

    # Side-effects done outside the per-chunk acquire so the connection isn't
    # held while we touch the stats cache / schedule webhook send tasks. The
    # stats entry is invalidated ONCE after the whole document. Send tasks for
    # the deliveries whose outbox rows are already committed get scheduled
    # here.
    if memory_ids:
        await _lc.bump_visibility_epoch(
            "document_import",
            drop_stats_keys=("stats:global",),
        )
        if pending_delivery_ids:
            try:
                from mnemos.core.lifecycle import _schedule_delivery_attempt
                from mnemos.webhooks.sender import _attempt_delivery

                for delivery_id in pending_delivery_ids:
                    _schedule_delivery_attempt(_attempt_delivery(delivery_id))
            except Exception:
                # Schedule failure is benign — the delivery rows
                # are already committed in webhook_deliveries with
                # status='pending'; the recovery worker will pick
                # them up on its next pass.
                logger.warning(
                    "document_import: send-task scheduling failed for %d "
                    "deliveries (recovery worker will pick them up)",
                    len(pending_delivery_ids),
                    exc_info=True,
                )

    payload = {
        "source_file": file.filename,
        "memories_created": len(memory_ids),
        "memory_ids": memory_ids,
        "chunks_processed": len(chunks),
        "errors": errors,
        "metadata": doc_metadata,
        "total_text_length": len(full_text),
    }
    # ``unconfirmed_memory_ids`` is populated only when an
    # infra-class error fires AFTER the chunk's INSERT statement
    # was accepted but BEFORE / during commit-ack. The row may or
    # may not have committed — the helper cannot tell from the
    # client side.
    #
    # Round-68 shipped the stable-chunk-identity primitive
    # (``import_chunk_key`` + partial UNIQUE + ``ON CONFLICT
    # (import_chunk_key) DO UPDATE ... RETURNING id``), so a
    # client retry of the same import will hit the existing row
    # via ON CONFLICT and the canonical id surfaces in
    # ``memory_ids`` on the retry response. The unconfirmed list
    # is still surfaced on the FIRST 503 response so clients can
    # query immediately if they want, but auto-retry is now safe.
    #
    # Pre-round-68 deployments (v4.1.x, or v4.2.0a14 alphas
    # without the migration applied) saw a duplicate-creation
    # hazard on retry because ``new_memory_id()`` is non-
    # deterministic. See DOCUMENT_IMPORT_GUIDE.md for the pre-
    # migration retry contract operators on those deployments
    # should follow.
    if unconfirmed_memory_ids:
        payload["unconfirmed_memory_ids"] = unconfirmed_memory_ids
    # Status-code contract:
    #   * All chunks committed → 200 OK.
    #   * Infra failure (pool acquire / connection drop) at any
    #     point → 503 with committed-chunks payload preserved
    #     (body retains memory_ids + memories_created so retry-
    #     aware clients reconcile partial commits, codex round-3
    #     of round-62).
    #   * Some chunks committed, some rolled back (content errors)
    #     → 207 Multi-Status.
    #   * Zero chunks committed (content errors) → 502 Bad Gateway.
    # Helper returns ``(payload, status_code)``. Caller routes
    # decide how to surface — single-file /import wraps in
    # JSONResponse, multi-file /batch-import folds status_code
    # into each per-file dict.
    if infra_failure is not None:
        return payload, 503
    if errors and not memory_ids:
        return payload, 502
    if errors:
        return payload, 207
    return payload, 200


# Route: POST /v1/documents/import
@router.post("/import", response_model=dict)
async def import_document(
    file: UploadFile = File(...),
    category: str = Form("documents"),
    subcategory: Optional[str] = Form(None),
    permission_mode: Optional[int] = Form(None),
    project_tag: str = Form(...),
    allow_archive_snapshot: bool = Form(False),
    user: UserContext = Depends(get_current_user),
):
    """Import document file into MNEMOS as memory records.

    Supported formats: PDF, DOCX, PPTX, XLSX, TXT, MD, HTML

    Returns: {
        source_file: filename,
        memories_created: number of memory records,
        memory_ids: list of created memory UUIDs,
        chunks_processed: number of content chunks,
        errors: any chunk-level errors,
        metadata: extracted document metadata,
        total_text_length: total character count
    }
    """
    require_write_allowed()
    payload, status_code = await import_memories_from_document(
        file,
        category,
        subcategory,
        permission_mode,
        project_tag,
        allow_archive_snapshot,
        user,
        route_label="POST /v1/documents/import",
    )
    if status_code == 200:
        return payload
    return JSONResponse(status_code=status_code, content=payload)


# Route: POST /v1/documents/batch-import
@router.post("/batch-import", response_model=list)
async def batch_import_documents(
    files: List[UploadFile] = File(...),
    category: str = Form("documents"),
    permission_mode: Optional[int] = Form(None),
    project_tag: str = Form(...),
    allow_archive_snapshot: bool = Form(False),
    user: UserContext = Depends(get_current_user),
):
    """Batch import multiple documents into MNEMOS.

    Returns list of import results (one per document).
    """
    require_write_allowed()
    # Validate permission_mode at the batch boundary so an invalid value
    # fails the whole request fast — otherwise the per-file try/except
    # below would swallow the 422 into a per-file error result.
    _validate_permission_mode(permission_mode, default=600)
    _validate_project_tag(project_tag)
    # Pre-loop backend check so a missing lifecycle backend escapes uncaught
    # instead of being folded into a per-file result.
    backend_or_503()
    results = []
    has_partial_or_full_failure = False
    for file in files:
        try:
            payload, status_code = await import_memories_from_document(
                file,
                category=category,
                subcategory=None,
                permission_mode=permission_mode,
                project_tag=project_tag,
                allow_archive_snapshot=allow_archive_snapshot,
                user=user,
                route_label="POST /v1/documents/batch-import",
            )
            # Fold the per-file status_code into the result dict
            # so batch clients can distinguish per-file 200 / 207
            # / 502 without inspecting Response internals.
            entry = {**payload, "status_code": status_code}
            results.append(entry)
            if status_code != 200:
                has_partial_or_full_failure = True
        except HTTPException as e:
            results.append(
                {
                    "source_file": file.filename,
                    "error": e.detail,
                    "memories_created": 0,
                    "status_code": e.status_code,
                }
            )
            has_partial_or_full_failure = True
    # Top-level batch HTTP status — codex round-3 of round-47
    # caught that "all files had memories_created=0" wasn't the
    # right 502 trigger: empty-file 400s, Docling-missing 501s,
    # database-unavailable 503s would all match that condition
    # and falsely look like retryable gateway failures.
    #
    # Aggregate from per-file ``status_code`` instead:
    #   * 200 — every file fully imported.
    #   * 503 — at least one file hit a deployment-level
    #          unavailability 503 (helper's pool check fired
    #          mid-batch after the pre-loop check passed). The
    #          per-file try/except HTTPException would otherwise
    #          fold the 503 into a 207 body and hide a database
    #          outage behind a success-shaped response (codex
    #          round-2 of round-62).
    #   * 502 — every file had status_code=502 (full batch
    #          import rollback; retryable infrastructure issue).
    #   * 207 — any other mixed failure shape (clients SHOULD
    #          inspect per-file ``status_code`` to decide retry
    #          policy per file; in particular a 4xx in a per-file
    #          entry means "fix the input, don't retry").
    #
    # 503 is checked BEFORE the all-502 path so a single mid-batch
    # 503 escapes correctly even if every other file aborted with
    # 502. The body still preserves per-file results so retry-
    # aware clients can distinguish committed files from rolled-
    # back / unsupported ones.
    if has_partial_or_full_failure:
        per_file_statuses = [int(r.get("status_code", 0)) for r in results]
        # CF-09 fence (MN-05): a deletion refusal is per-SCOPE, not per-file --
        # every file in the batch writes under the caller's one (owner_id,
        # namespace), so nothing in the request was accepted. Answer 409 as a
        # whole (the verdict the single create gives) instead of the 207 below,
        # which would read as "some files imported" with only a per-file error
        # string standing in for the rejection. Checked before 503/502 for the
        # same reason 503 precedes the all-502 path: the fence verdict is the
        # cause, and it is not retryable.
        any_409 = any(code == 409 for code in per_file_statuses)
        any_503 = any(code == 503 for code in per_file_statuses)
        all_502 = not any_503 and len(per_file_statuses) > 0 and all(code == 502 for code in per_file_statuses)
        if any_409:
            top = 409
        elif any_503:
            top = 503
        elif all_502:
            top = 502
        else:
            top = 207
        return JSONResponse(
            status_code=top,
            content=results,
        )
    return results
