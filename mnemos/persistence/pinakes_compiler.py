"""PINAKES compiler service — the compile step applied through storage.

This module is the service that binds the pure compile rules in
:mod:`mnemos.domain.pinakes.compiler` to the storage contract
:class:`mnemos.persistence.base.CompiledRecordRepository`, which every
shipped engine serves (SQLite, PostgreSQL, MySQL, MariaDB, Oracle, Db2). It
owns the three compile guarantees the task names, and nothing else:

* **Cited claims.** Every claim written through
  :meth:`PinakesCompiler.compile_namespace` carries a citation — the source
  memory ids, the quoted span, and the content hashes — completed by
  :func:`~mnemos.domain.pinakes.compiler.complete_citation`. A claim
  without a citation is refused with
  :class:`~mnemos.domain.pinakes.compiler.UncitedClaim` before any write is
  planned, so an uncited claim never reaches the repository.
* **Incremental compile.** :meth:`PinakesCompiler.compile_namespace` reads
  the stored provenance of every record through the repository's reverse
  index (:meth:`CompiledRecordRepository.records_for_source` and
  :meth:`list_record_sources`) and re-processes only the sources whose
  content hash changed since the last compile. A record whose every cited
  source is unchanged is left untouched — not rebuilt, not re-stamped. The
  decision is :func:`~mnemos.domain.pinakes.compiler.plan_incremental`.
* **Concept dedup and merge.** Records that share a normalized concept key
  (:func:`~mnemos.domain.pinakes.compiler.normalize_concept_key`) are merged
  deterministically through
  :func:`~mnemos.domain.pinakes.compiler.merge_concept_records`: citations
  are unioned, provenance is kept, and a merge that would drop a claim is
  refused with
  :class:`~mnemos.domain.pinakes.compiler.MergeConflict`.

The language-model call sits behind
:class:`~mnemos.domain.pinakes.compiler.ModelCompiler`; the tests run on
the deterministic :class:`~mnemos.domain.pinakes.compiler.FakeModelCompiler`
and need no network. Every write runs inside a caller-supplied
:class:`~mnemos.persistence.base.Transaction` (or the service's own
transaction when none is given), so a compile, a recompile or a source-change
marking commits or rolls back as one unit on every engine.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any, Protocol

from mnemos.core.pinakes_rules import (
    COMPILER_VERSION,
    CompileError,
    Citation,
    CompiledClaim,
    CompiledRecordPlan,
    MergeConflict,
    MergeInput,
    MergePlan,
    ModelCompiler,
    RecordDraft,
    SourceSnapshot,
    StoredProvenance,
    UncitedClaim,
    claim_order_key,
    compile_record,
    merge_concept_records,
    normalize_concept_key,
    normalize_content_hash,
    plan_incremental,
    slug_for_subject,
)
from mnemos.persistence.base import (
    CompiledRecordRepository,
    MemoryRepository,
    StaleContentHash,
    Transaction,
    require_pinakes_records,
)


class _TransactionSource(Protocol):
    """Anything that opens a backend-neutral transaction (the backend facade)."""

    def transactional(self, **kwargs: Any) -> Any: ...


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    """Read one column from a row that may be a mapping or a tuple-like."""
    getter = getattr(row, "get", None)
    if callable(getter):
        return getter(key, default)
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return default


def _stored_provenance(rows: Sequence[Mapping[str, Any]]) -> tuple[StoredProvenance, ...]:
    """Shape the repository's provenance rows into domain provenance entries."""
    return tuple(
        StoredProvenance(
            source_memory_id=str(row["source_memory_id"]),
            source_version=int(row["source_version"]) if row.get("source_version") is not None else None,
            content_hash=row.get("content_hash"),
            permission=row.get("permission"),
            vault_state=row.get("vault_state"),
        )
        for row in rows
    )


def _snapshot_from_memory_row(memory_id: str, row: Mapping[str, Any] | None) -> SourceSnapshot | None:
    """Build one source snapshot from a ``fetch_memory_by_id`` row.

    The content hash is the row's stored ``content_hash`` when the engine
    projects it, and recomputed from ``content`` otherwise, so the snapshot
    carries the same hash the memory store would compute. A missing row
    (the source was deleted) yields ``None`` — the caller reports the source
    as gone rather than fabricating a snapshot.
    """
    if row is None:
        return None
    content = _row_get(row, "content")
    stored_hash = _row_get(row, "content_hash")
    content_hash = str(stored_hash) if stored_hash else normalize_content_hash(content)
    version = _row_get(row, "version")
    return SourceSnapshot(
        memory_id=memory_id,
        content="" if content is None else str(content),
        version=int(version) if version is not None else None,
        content_hash=content_hash,
        permission=_row_get(row, "permission"),
        vault_state=_row_get(row, "vault_state"),
    )


class PinakesCompiler:
    """The compile step bound to one backend facade.

    The service reads the compiled-record repository through
    :func:`~mnemos.persistence.base.require_pinakes_records` (so a backend
    that has not advertised the capability fails with the usual 503-mapped
    error) and the raw memories through ``backend.memories``. It never
    touches a table or a driver directly: every read and write goes through
    the two ABCs, so the same compile runs on SQLite as on Db2.
    """

    def __init__(self, backend: Any, model: ModelCompiler) -> None:
        self._backend = backend
        self._model = model

    @classmethod
    def from_backend(cls, backend: object, model: ModelCompiler) -> "PinakesCompiler":
        """Build a compiler over ``backend``; raise if it cannot serve it."""
        require_pinakes_records(backend)
        return cls(backend, model)

    @property
    def _repo(self) -> CompiledRecordRepository:
        return require_pinakes_records(self._backend)

    @property
    def _memories(self) -> MemoryRepository:
        memories = getattr(self._backend, "memories", None)
        if memories is None:
            raise RuntimeError("backend exposes no memory repository")
        return memories

    async def _read_sources(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, SourceSnapshot]:
        """Read the raw source memories the compile run will cite.

        Each id is read through the memory repository's ABC
        (:meth:`MemoryRepository.fetch_memory_by_id`), which applies the
        live-row predicate on every engine. A source that no longer exists
        is absent from the returned mapping — the incremental decision
        reads that absence as "the source is gone" and marks its records
        dirty rather than compiling against a phantom.
        """
        snapshots: dict[str, SourceSnapshot] = {}
        for memory_id in dict.fromkeys(memory_ids):
            row = await self._memories.fetch_memory_by_id(tx, memory_id)
            snapshot = _snapshot_from_memory_row(memory_id, row)
            if snapshot is not None:
                snapshots[memory_id] = snapshot
        return snapshots

    async def compile_namespace(
        self,
        *,
        namespace: str,
        tx: Transaction | None = None,
    ) -> list[CompiledRecordPlan]:
        """Compile the records of ``namespace`` incrementally.

        The run reads every record in the namespace, reads the raw sources
        each record cites, and recompiles only the records whose cited
        sources changed (or whose sources were deleted). A record whose
        every cited source is unchanged is left untouched. The compiled
        plans are returned in slug order; the writes themselves happen
        through :meth:`_write_plan` so the caller sees the same plans the
        service stored.
        """
        repo = self._repo
        async with self._transaction(tx) as active_tx:
            records = await repo.list_records(active_tx, namespace=namespace)
            plans: list[CompiledRecordPlan] = []
            for record in records:
                slug = record["slug"]
                source_rows = await repo.list_record_sources(active_tx, namespace=namespace, slug=slug)
                stored = _stored_provenance(source_rows)
                memory_ids = [entry.source_memory_id for entry in stored]
                current = await self._read_sources(active_tx, memory_ids)
                decision = plan_incremental(stored, current)
                if not decision.recompile:
                    # Every cited source is unchanged: the record is left
                    # untouched — not rebuilt, not re-stamped, not re-hashed.
                    continue
                if not current:
                    # Every cited source is gone: the record cannot be
                    # recompiled against phantoms, so it is deleted rather
                    # than left empty (the same rule the repository's
                    # ``delete_record`` docstring states).
                    await repo.delete_record(active_tx, namespace=namespace, slug=slug)
                    continue
                draft = await self._draft_for_record(active_tx, namespace, slug, current)
                if draft is None:
                    continue
                plan = compile_record(draft, current)
                await self._write_plan(
                    active_tx,
                    namespace=namespace,
                    slug=slug,
                    plan=plan,
                    expected_revision=record.get("revision"),
                    sources=current,
                )
                plans.append(plan)
            return plans

    async def compile_sources(
        self,
        *,
        namespace: str,
        memory_ids: Sequence[str],
        tx: Transaction | None = None,
    ) -> list[CompiledRecordPlan]:
        """Compile raw memories into records, creating a record the first time.

        ``compile_namespace`` only recompiles records that already exist.
        This is the entry that makes the first one: it reads the named
        sources, asks the model for drafts, and writes each draft through
        the same fenced ``replace_record`` the incremental path uses. A
        draft whose concept already has a record replaces it under that
        record's stored revision; a new concept is written with no expected
        revision. No transaction is held across the model call: the sources
        are read, the transaction closes, the model runs, and the write
        re-reads every source and refuses the whole batch if any changed
        in between, so a compile never records a claim against text that is
        no longer there.
        """
        ids = list(dict.fromkeys(memory_ids))
        if not ids:
            return []
        async with self._transaction(tx) as read_tx:
            snapshots = await self._read_sources(read_tx, ids)
        missing = [memory_id for memory_id in ids if memory_id not in snapshots]
        if missing:
            raise CompileError("a named source memory does not exist or is not readable")
        drafts = await self._model.compile(list(snapshots.values()))
        planned: list[tuple[str, CompiledRecordPlan]] = []
        for draft in drafts:
            keyed = draft.with_concept_key()
            planned.append((slug_for_subject(keyed.subject), compile_record(keyed, snapshots)))
        if not planned:
            return []
        async with self._transaction(tx) as write_tx:
            fresh = await self._read_sources(write_tx, ids)
            for memory_id, before in snapshots.items():
                now = fresh.get(memory_id)
                if now is None or now.content_hash != before.content_hash:
                    raise StaleContentHash(f"source {memory_id} changed while the model ran")
            repo = self._repo
            for slug, plan in planned:
                revision = await repo.get_revision(write_tx, namespace=namespace, slug=slug)
                await self._write_plan(
                    write_tx,
                    namespace=namespace,
                    slug=slug,
                    plan=plan,
                    expected_revision=revision,
                    sources=fresh,
                )
        return [plan for _, plan in planned]

    async def _draft_for_record(
        self,
        tx: Transaction,
        namespace: str,
        slug: str,
        current: Mapping[str, SourceSnapshot],
    ) -> RecordDraft | None:
        """Ask the model for the drafts covering the changed sources.

        The model is handed the fresh snapshots of the sources the record
        cites; the drafts it returns are the record's new content. A model
        that returns no draft for the record leaves it untouched (the
        compile produced nothing to write), which is the incremental no-op
        the run reports rather than an error.
        """
        drafts = await self._model.compile(list(current.values()))
        for draft in drafts:
            if normalize_concept_key(draft.subject) == normalize_concept_key(slug):
                return draft
        # The model keyed its drafts by concept, not slug; fall back to the
        # first draft whose claims cite one of the record's sources.
        source_ids = set(current)
        for draft in drafts:
            if any(memory_id in source_ids for claim in draft.claims for memory_id in claim.source_memory_ids):
                return draft
        return None

    async def _write_plan(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        plan: CompiledRecordPlan,
        expected_revision: int | None,
        sources: Mapping[str, SourceSnapshot],
    ) -> Any:
        """Write one compiled plan through the repository's fenced write."""
        repo = self._repo
        claim_rows = [{"claim_text": claim.text, **claim.citation.to_row()} for claim in plan.claims]
        source_rows = [
            sources[memory_id].to_source_row()
            for memory_id in dict.fromkeys(
                memory_id
                for claim in plan.claims
                for memory_id in claim.citation.source_memory_ids
                if memory_id in sources
            )
        ]
        return await repo.replace_record(
            tx,
            namespace=namespace,
            slug=slug,
            subject=plan.subject,
            gist=plan.gist or None,
            body=plan.body or None,
            entities=list(plan.entities),
            valid_from=plan.valid_from,
            valid_until=plan.valid_until,
            confidence=plan.confidence,
            content_hash=plan.content_hash,
            permission=plan.permission,
            compiler_version=COMPILER_VERSION,
            claims=claim_rows,
            sources=source_rows,
            expected_revision=expected_revision,
        )

    async def merge_concept(
        self,
        *,
        namespace: str,
        concept_key: str,
        tx: Transaction | None = None,
    ) -> MergePlan | None:
        """Merge every record of ``namespace`` sharing ``concept_key``.

        The records are read through the repository, compiled into plans
        (their claims completed and hashed), and merged deterministically
        through
        :func:`~mnemos.domain.pinakes.compiler.merge_concept_records`. The
        merged plan is written to the surviving record's slug (the lowest
        one, so the write target is stable across runs) with its revision
        as the fence, so a concurrent writer is refused rather than
        interleaved. Before the write the concept's record set is re-read
        and compared against the set the merge was planned against: a
        record added, removed or rewritten in between raises
        :class:`~mnemos.domain.pinakes.compiler.MergeConflict` instead of
        merging against a moving target. After the write, every folded
        record is deleted, so the deduplication is a deduplication — the
        merged record is the only one the concept keeps. A namespace with
        no record for the key returns ``None``; a merge that would drop a
        claim is refused with
        :class:`~mnemos.domain.pinakes.compiler.MergeConflict` before any
        write.
        """
        repo = self._repo
        async with self._transaction(tx) as active_tx:
            records = await repo.list_records(active_tx, namespace=namespace)
            concept_revisions: dict[str, int] = {}
            inputs: list[MergeInput] = []
            for record in records:
                slug = record["slug"]
                subject = record.get("subject") or slug
                if normalize_concept_key(subject) != concept_key:
                    continue
                concept_revisions[slug] = int(record.get("revision") or 0)
                source_rows = await repo.list_record_sources(active_tx, namespace=namespace, slug=slug)
                claim_rows = await repo.list_claims(active_tx, namespace=namespace, slug=slug)
                plan = self._plan_from_rows(record, claim_rows)
                if plan is None:
                    continue
                inputs.append(
                    MergeInput(
                        slug=slug,
                        revision=int(record.get("revision") or 0),
                        plan=plan,
                        provenance=_stored_provenance(source_rows),
                        stale_at=record.get("stale_at"),
                    )
                )
            if not inputs:
                return None
            # Fence the read-modify-write: the concept's record set must
            # still be exactly what the merge was planned against. A record
            # added, removed or rewritten between the first read and this
            # check would make the merged plan stale — refuse rather than
            # silently fold (or silently ignore) a record nobody read.
            current_revisions = await self._read_concept_revisions(
                active_tx,
                namespace=namespace,
                concept_key=concept_key,
            )
            if current_revisions != concept_revisions:
                raise MergeConflict("the concept's record set changed during the merge")
            merged = merge_concept_records(inputs)
            # The survivor is the lowest slug — the same record
            # merge_concept_records kept — so the revision fence and the
            # deletion target agree regardless of the read order.
            survivor = min(inputs, key=lambda item: item.slug)
            await self._write_merged(
                active_tx,
                namespace=namespace,
                merged=merged,
                expected_revision=survivor.revision,
            )
            # Folded records go with the merge: their claims and
            # provenance were unioned into the survivor, so keeping them
            # would leave the concept with near-duplicates — the exact
            # failure the dedup rule exists to prevent.
            for lost in inputs:
                if lost.slug == survivor.slug:
                    continue
                await repo.delete_record(active_tx, namespace=namespace, slug=lost.slug)
            return merged

    async def _read_concept_revisions(
        self,
        tx: Transaction,
        *,
        namespace: str,
        concept_key: str,
    ) -> dict[str, int]:
        """Re-read the concept's record set as ``{slug: revision}``.

        The merge's race fence: compared against the set the merge was
        planned against before any write runs.
        """
        repo = self._repo
        records = await repo.list_records(tx, namespace=namespace)
        revisions: dict[str, int] = {}
        for record in records:
            slug = record["slug"]
            subject = record.get("subject") or slug
            if normalize_concept_key(subject) != concept_key:
                continue
            revisions[slug] = int(record.get("revision") or 0)
        return revisions

    def _plan_from_rows(
        self,
        record: Mapping[str, Any],
        claim_rows: Sequence[Mapping[str, Any]],
    ) -> CompiledRecordPlan | None:
        """Rebuild a compiled plan from the repository's stored rows.

        The claims are read back with their citations and re-ordered by the
        deterministic key; the record's header fields (subject, tiers,
        entities, validity window, confidence, permission) are carried
        through unchanged. A record with no claims yields ``None`` — there
        is nothing to merge.
        """
        claims: list[CompiledClaim] = []
        for row in claim_rows:
            citation = Citation(
                source_memory_ids=tuple(row.get("source_memory_ids") or ()),
                quote=str(row.get("quote") or ""),
                source_span=str(row.get("source_span") or ""),
                quote_hash=str(row.get("quote_hash") or ""),
                source_hashes=tuple(row.get("source_hashes") or ()),
            )
            claims.append(
                CompiledClaim(
                    order=int(row.get("claim_index") or 0), text=str(row.get("claim_text") or ""), citation=citation
                )
            )
        claims.sort(key=claim_order_key)
        claims = tuple(replace(claim, order=index) for index, claim in enumerate(claims))
        subject = str(record.get("subject") or record.get("slug") or "")
        return CompiledRecordPlan(
            subject=subject,
            claims=claims,
            entities=tuple(record.get("entities") or ()),
            gist=str(record.get("gist") or ""),
            body=str(record.get("body") or ""),
            confidence=float(record.get("confidence") or 0.5),
            valid_from=record.get("valid_from"),
            valid_until=record.get("valid_until"),
            permission=record.get("permission"),
            content_hash=str(record.get("content_hash") or ""),
            concept_key=normalize_concept_key(subject),
        )

    async def _write_merged(
        self,
        tx: Transaction,
        *,
        namespace: str,
        merged: MergePlan,
        expected_revision: int,
    ) -> Any:
        """Write a merged plan to the surviving record's slug."""
        repo = self._repo
        claim_rows = [{"claim_text": claim.text, **claim.citation.to_row()} for claim in merged.claims]
        # Carry permission and vault_state through merged.provenance into the
        # written rows so a vaulted or restricted source keeps its recorded
        # state after the merge — the same fields the compile path writes via
        # SourceSnapshot.to_source_row.
        source_rows = [
            {
                "source_memory_id": entry.source_memory_id,
                "source_version": entry.source_version,
                "content_hash": entry.content_hash,
                **({"permission": dict(entry.permission)} if entry.permission is not None else {}),
                **({"vault_state": entry.vault_state} if entry.vault_state is not None else {}),
            }
            for entry in merged.provenance
        ]
        return await repo.replace_record(
            tx,
            namespace=namespace,
            slug=merged.slug,
            subject=merged.subject,
            gist=merged.gist or None,
            body=merged.body or None,
            entities=list(merged.entities),
            valid_from=merged.valid_from,
            valid_until=merged.valid_until,
            confidence=merged.confidence,
            content_hash=merged.content_hash,
            permission=merged.permission,
            compiler_version=COMPILER_VERSION,
            claims=claim_rows,
            sources=source_rows,
            expected_revision=expected_revision,
        )

    def _transaction(self, tx: Transaction | None) -> Any:
        """Return the caller's transaction, or open the service's own."""
        if tx is not None:
            return _YieldedTransaction(tx)
        return self._backend.transactional()


class _YieldedTransaction:
    """A context manager that yields an existing transaction unchanged.

    The service methods accept a caller-supplied transaction so a compile
    can commit with whatever else the caller did in the same unit of work.
    When no transaction is given the service opens its own; this wrapper
    makes the two forms one ``async with`` shape without re-opening or
    committing the caller's transaction.
    """

    def __init__(self, tx: Transaction) -> None:
        self._tx = tx

    async def __aenter__(self) -> Transaction:
        return self._tx

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


__all__ = [
    "CompileError",
    "PinakesCompiler",
    "StaleContentHash",
    "UncitedClaim",
]
