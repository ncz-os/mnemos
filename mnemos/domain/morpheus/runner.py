"""MORPHEUS run orchestrator.

Creates a morpheus_runs row, walks through the configured phases, and
commits status + counters as it goes. Each phase is a separate async
function; the runner tags every memory mutation with morpheus_run_id so
rollback can delete run-created rows and restore in-place mutations.

The default pipeline is REPLAY → CLUSTER → SYNTHESISE → COMMIT. The
optional CONSOLIDATE phase can be enabled between CLUSTER and SYNTHESISE
once an operator is ready for soft mutation paths.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import replace
from fastapi import HTTPException
import json
import logging
import math
from typing import Any, AsyncIterator, List, Literal, Optional, Tuple
from uuid import UUID, uuid4

# asyncpg is still referenced for the ``pool: asyncpg.Pool`` type hints
# on the raw-SQL phases (``phase_consolidate`` / ``phase_synthesise`` /
# ``phase_extract``) and ``run_dream``.  ``phase_replay`` and
# ``phase_cluster`` retain the parameter only for backwards compatibility;
# their SQL now goes through ``backend.morpheus``.
import asyncpg  # noqa: F401
import numpy as np

from mnemos.persistence.morpheus_jobs import MorpheusExecutionActive as AdvisoryExecutionActive
from mnemos.persistence.morpheus_queue import LeaseLost, MorpheusExecutionActive

from mnemos.core.config import (
    get_settings,
    hot_rs_enabled,
    morpheus_orphan_timeout_hours_env,
    runtime_env_bool_from,
)
from mnemos.core.extras import is_extra_installed
from mnemos.core.native_accel import load_hot_rs
from mnemos.core.ids import new_memory_id
from mnemos.domain.deletion_fence import assert_no_active_deletion
from mnemos.persistence.base import AuditPersistence, Transaction
from mnemos.persistence.deletion_fence import DeletionFenceUnavailable
from mnemos.persistence.savepoint_state import (
    _FATAL_SAVEPOINT_TXS,
    clear_fatal_savepoint_marks,  # noqa: F401 — retained as a test-facing compatibility hook
    clear_savepoint_fatal as _clear_savepoint_fatal,
    mark_savepoint_fatal as _mark_savepoint_fatal,
    savepoint_rollback_marked,  # noqa: F401 — retained as a test-facing compatibility hook
    is_transaction_fatal_error as _is_transaction_fatal_error,
)

logger = logging.getLogger(__name__)

_PRE_CONSOLIDATE_PERMISSION_KEY = "pre_consolidate_permission_mode"
_CONSOLIDATED_PERMISSION_MODE = 400
_DEFAULT_ORPHAN_TIMEOUT_HOURS = 2.0
_ORPHAN_TIMEOUT_ENV = "MNEMOS_MORPHEUS_ORPHAN_TIMEOUT_HOURS"
# Item 11a: removed ``_ORPHAN_TIMEOUT_ERROR`` — the
# ``orphan_timeout_sweep`` literal now lives inside each per-backend
# ``MorpheusRepository._ORPHAN_TIMEOUT_ERROR`` class constant so the
# magic value is owned by the backend that emits it.


class MorpheusExtractionError(RuntimeError):
    """A provider or response failure that must leave a memory retryable."""


# Item 11a: removed ``_SWEEP_ORPHAN_RUNS_SQL`` — the legacy raw-asyncpg
# CTE-with-FOR-UPDATE-SKIP-LOCKED sweep is now owned by
# ``PostgresMorpheusRepository._SWEEP_ORPHAN_RUNS_SQL``. The runner
# routes through ``backend.morpheus.sweep_orphan_runs`` instead.


def _queue_enabled(backend: Any) -> bool:
    """Whether ``backend`` serves the lease-based queued-execution contract."""
    from mnemos.persistence.morpheus_queue import queue_served_by

    return queue_served_by(backend)


async def _write_morpheus_audit_entry(
    backend: AuditPersistence,
    tx: Transaction,
    *,
    op: Literal["create", "update"],
    memory_id: str,
    writer_id: str,
) -> None:
    """Sign a stored MORPHEUS mutation in the phase transaction.

    Mirrors the MPF/CHARON import audit contract: audit write happens inside
    the caller's transaction so a chain failure rolls back the memory mutation.
    Honors MNEMOS_AUDIT_CHAIN=on/required semantics:
    - ``on``: best-effort — audit-local errors (constraint, signing, encode) are
      logged and swallowed with the savepoint. Transaction-fatal errors (deadlock,
      timeout, aborted-transaction state) are NOT swallowable: re-raise so the
      run fails and rolls back.
    - ``required``: hard fail — the error propagates and the entire
      transaction (data + audit) rolls back.
    """
    if getattr(backend, "audit_chain", None) is None:
        return
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_snapshot_audit_entry
    from mnemos.core.config import audit_chain_enabled_flag, audit_chain_required_flag, get_settings

    if not audit_chain_enabled_flag():
        return
    session_secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
    if not session_secret:
        raise RuntimeError(
            "MNEMOS_AUDIT_CHAIN is enabled but session_secret is empty; "
            "refusing MORPHEUS phase without a signing secret (set "
            "MNEMOS_SESSION_SECRET or unset MNEMOS_AUDIT_CHAIN)."
        )
    required = audit_chain_required_flag()
    try:
        async with tx.savepoint():
            try:
                await write_snapshot_audit_entry(
                    backend,
                    tx,
                    op=op,
                    memory_id_str=memory_id,
                    snapshot=await fetch_audit_snapshot(tx, memory_id, lock=False),
                    writer_id=writer_id,
                    session_secret=session_secret,
                    required=required,
                    enforce_continuity=True,
                )
            except Exception as exc:
                # O04-FIX13c: on the MySQL family a transaction-fatal audit
                # error (server deadlock 1213, lock wait timeout 1205,
                # ER_CHECKREAD 1020) leaves the savepoint GONE: the server
                # rolled the whole transaction back, so the savepoint context
                # manager's ``ROLLBACK TO SAVEPOINT`` fails with 1305 "SAVEPOINT
                # does not exist" and would REPLACE the original error the
                # caller must surface. Mark the savepoint so its rollback step
                # is skipped and the ORIGINAL exception propagates untouched;
                # the outer run transaction rolls back and fails cleanly.
                if _is_transaction_fatal_error(exc):
                    _mark_savepoint_fatal(tx)
                raise
    except Exception as exc:
        # Classify transaction-fatal errors that have ALREADY rolled back the
        # data transaction server-side. In ON mode, these must NOT be swallowed:
        # the run must fail and roll back, not continue with a broken transaction.
        if _is_transaction_fatal_error(exc):
            # In REQUIRED mode, always raise
            if required:
                raise
            # In ON mode, still raise: the transaction is already broken
            logger.warning(
                "[AUDIT_MORPHEUS] transaction-fatal audit write error op=%s memory=%s — "
                "re-raising (transaction already rolled back server-side) (code=O04-FIX11)",
                op,
                memory_id,
            )
            raise
        # Audit-local errors (constraint, signing, encode) are swallowable in ON mode
        if required:
            raise
        logger.warning(
            "[AUDIT_MORPHEUS] best-effort audit write failed op=%s memory=%s — "
            "data transaction unaffected (code=O04-FIX9)",
            op,
            memory_id,
        )
    finally:
        # The mark only has to survive until the savepoint context above
        # has unwound; drop it here so a recycled ``id(tx)`` can never
        # suppress an unrelated later savepoint rollback.
        _clear_savepoint_fatal(tx)


@dataclass(frozen=True)
class _ExecutionLease:
    """The claim a queued worker holds while it executes one run."""

    run_id: str
    owner: str
    token: str


#: The lease the current execution holds, when it runs under one.
#:
#: Set by :func:`execute_existing_run` for the duration of a claimed run and
#: read by :func:`run_tx`, so every transaction the run writes through can
#: fence itself without a token parameter threaded through every phase
#: helper. A context variable (rather than a global) keeps concurrent runs in
#: one process from seeing each other's token, and the value is invisible
#: outside the task that set it, so a cron-triggered run never inherits a
#: worker's lease.
_ACTIVE_LEASE: ContextVar[_ExecutionLease | None] = ContextVar("mnemos_morpheus_active_lease", default=None)


@asynccontextmanager
async def _run_transaction(backend: Any, *, run_id: str | None = None) -> AsyncIterator[Any]:
    """One write transaction for a run, fenced by the active lease.

    Opens ``backend.transactional()`` and, when the run executes under a
    lease, verifies that lease before yielding the handle. The verification
    runs inside the transaction and against the database clock, so a worker
    whose lease expired, was released, or was superseded raises
    :class:`~mnemos.persistence.morpheus_queue.LeaseLost` and the
    transaction rolls back before any of its writes land.

    ``run_id`` defaults to the leased run; a caller that writes a different
    run (the operator paths below) passes it explicitly and is only fenced
    when it is in fact the leased run.
    """
    lease = _ACTIVE_LEASE.get()
    async with backend.transactional() as tx:
        if lease is not None and (run_id is None or run_id == lease.run_id):
            _held = await backend.morpheus.verify_execution_lease(
                tx,
                lease.run_id,
                owner=lease.owner,
                token=lease.token,
            )
            if not _held:
                raise LeaseLost(f"MORPHEUS run {lease.run_id} is no longer leased by this worker")
        try:
            yield tx
        finally:
            # O04-FIX13c: never leak a fatal-savepoint mark past the
            # transaction that earned it — the mark is consulted by the
            # savepoint context managers while this transaction is alive,
            # and a leaked id could match a recycled object later.
            _FATAL_SAVEPOINT_TXS.discard(id(tx))
        if lease is not None and (run_id is None or run_id == lease.run_id):
            # Verify again immediately before the commit: a write that was
            # delayed past the deadline must not commit under an expired lease.
            # Raising here rolls the whole transaction back.
            if not await backend.morpheus.verify_execution_lease(
                tx,
                lease.run_id,
                owner=lease.owner,
                token=lease.token,
            ):
                raise LeaseLost(f"MORPHEUS run {lease.run_id} lease expired before its write committed")


def run_tx(backend: Any, *, run_id: str | None = None) -> Any:
    """Transaction context every MORPHEUS run write should use.

    Plain helper so call sites keep the ``async with`` shape of
    ``backend.transactional()``: the returned context manager performs the
    lease check (see :func:`_run_transaction`) before yielding the handle.
    """
    return _run_transaction(backend, run_id=run_id)


def _get_backend() -> Any:
    """Return the active persistence backend for MORPHEUS lifecycle helpers.

    Item 11a of the 12-item ABC migration: the 8 runner lifecycle
    functions (``begin_run`` / ``set_phase`` / ``update_counters`` /
    ``finish_run`` / ``fail_run`` / ``sweep_orphan_runs`` /
    ``rollback_run``) now route through ``backend.morpheus.*``. The
    phase functions continue to take a ``pool`` for their own raw SQL
    (out of scope for the ABC migration) and call these helpers via
    this lookup so the lifecycle calls land on the right backend
    without a phase-function signature change.

    The lookup is intentionally lazy: ``lifecycle.get_persistence_backend()``
    raises when no backend is wired, but the runner helpers call this
    at call time (not import time) so unit tests can ``monkeypatch``
    ``lifecycle.get_persistence_backend`` to return a backend mock.
    """
    from mnemos.core import lifecycle as _lc

    return _lc.get_persistence_backend()


# Optional Rust hot-path accelerator. Loaded lazily so the absence of
# the wheel on a given build host does NOT break the import - the
# Python implementation below stays the source of truth.
# Opt-in via env var MNEMOS_HOT_RS_ENABLED=1; default off until soak.
_HOT_RS = None
_HOT_RS_ENABLED = hot_rs_enabled()
if _HOT_RS_ENABLED:
    _HOT_RS = load_hot_rs(logger, "MORPHEUS clustering")


def _cosine_similarity(a: np.ndarray, b: np.ndarray) -> float:
    """Cosine similarity between two 1-D float vectors. Returns 0.0 if
    either vector has zero norm — keeps clustering deterministic when
    a degenerate embedding sneaks in."""
    na = float(np.linalg.norm(a))
    nb = float(np.linalg.norm(b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return float(np.dot(a, b) / (na * nb))


def _vector_to_float_list(vector: np.ndarray) -> list[float]:
    return [float(value) for value in vector]


def _cosine_similarities(query: np.ndarray, candidates: list[np.ndarray]) -> list[float]:
    """Score one query vector against candidate vectors.

    When opted in, dispatch the row-vs-clusters scoring work to the
    Rust batch helper. Any import/runtime mismatch falls back to the
    per-pair Python implementation, which remains the source of truth.
    """
    if _HOT_RS is not None:
        try:
            # The existing NumPy path raises on non-zero length
            # mismatches. Keep that behavior by avoiding Rust's
            # length-mismatch-to-0.0 semantics for this caller.
            if any(len(candidate) != len(query) for candidate in candidates):
                return [_cosine_similarity(query, candidate) for candidate in candidates]
            query_values = _vector_to_float_list(query)
            candidate_values = [_vector_to_float_list(candidate) for candidate in candidates]
            try:
                normalized = _HOT_RS.normalize_embeddings([query_values, *candidate_values])
                if len(normalized) == len(candidate_values) + 1:
                    query_values = [float(value) for value in normalized[0]]
                    candidate_values = [[float(value) for value in vector] for vector in normalized[1:]]
            except Exception:
                pass
            scores = _HOT_RS.cosine_batch(
                query_values,
                candidate_values,
            )
            if len(scores) == len(candidates):
                return [float(score) for score in scores]
        except Exception:
            pass
    return [_cosine_similarity(query, candidate) for candidate in candidates]


def _parse_pgvector(raw: object) -> Optional[np.ndarray]:
    """asyncpg returns a pgvector column as the literal text "[0.1, 0.2, ...]"
    when the type is not registered. Parse it to a float32 ndarray. Returns
    None if the value is null or unparseable."""
    if raw is None:
        return None
    if isinstance(raw, (list, tuple)):
        return np.asarray(raw, dtype=np.float32)
    if isinstance(raw, str):
        try:
            return np.asarray(json.loads(raw), dtype=np.float32)
        except (ValueError, json.JSONDecodeError):
            return None
    return None


def _parse_run_config(config_raw: object) -> dict:
    if config_raw is None:
        return {}
    if isinstance(config_raw, str):
        try:
            parsed = json.loads(config_raw)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return config_raw if isinstance(config_raw, dict) else {}


def _truthy(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return runtime_env_bool_from(value)
    return bool(value)


def _command_count(result: str) -> int:
    try:
        return int(str(result).rsplit(" ", 1)[-1])
    except ValueError:
        return 0


def _orphan_timeout_hours(max_age_hours: Optional[float] = None) -> float:
    if max_age_hours is not None:
        try:
            hours = float(max_age_hours)
        except (TypeError, ValueError):
            hours = _DEFAULT_ORPHAN_TIMEOUT_HOURS
        return hours if hours > 0 else _DEFAULT_ORPHAN_TIMEOUT_HOURS

    raw = morpheus_orphan_timeout_hours_env()
    if raw is None or not raw.strip():
        return _DEFAULT_ORPHAN_TIMEOUT_HOURS
    try:
        hours = float(raw)
    except ValueError:
        logger.warning(
            "[MORPHEUS] invalid %s=%r; using %.1fh orphan timeout",
            _ORPHAN_TIMEOUT_ENV,
            raw,
            _DEFAULT_ORPHAN_TIMEOUT_HOURS,
        )
        return _DEFAULT_ORPHAN_TIMEOUT_HOURS
    if hours <= 0:
        logger.warning(
            "[MORPHEUS] non-positive %s=%r; using %.1fh orphan timeout",
            _ORPHAN_TIMEOUT_ENV,
            raw,
            _DEFAULT_ORPHAN_TIMEOUT_HOURS,
        )
        return _DEFAULT_ORPHAN_TIMEOUT_HOURS
    return hours


# #183: removed `_metadata_has_key` — defined but never called.
# Metadata key checks are done inline at the call sites that need
# them, with the runtime type of the metadata field already
# normalized by the surrounding code.

# Item 11a: removed the legacy raw-asyncpg ``log_morpheus_run_memory_deletions``
# call site — the deletion-log audit insert is now part of each per-backend
# ``MorpheusRepository.rollback_run`` impl (Postgres / SQLite / MySQL /
# MariaDB / Oracle / Db2) so the same callable signature holds across all
# six backends.


def _consolidate_enabled(config: Optional[dict]) -> bool:
    configured = config.get("consolidate", False) if isinstance(config, dict) else False
    return _truthy(configured) or bool(get_settings().morpheus.consolidate)


def _extract_enabled(config: Optional[dict]) -> bool:
    configured = config.get("extract", False) if isinstance(config, dict) else False
    return _truthy(configured) or bool(get_settings().morpheus.extract)


def _extract_verify_enabled(config: Optional[dict]) -> bool:
    configured = config.get("extract_verify", False) if isinstance(config, dict) else False
    return _truthy(configured) or bool(get_settings().morpheus.extract_verify)


@dataclass(frozen=True)
class ExtractedTriple:
    subject: str
    predicate: str
    object: str
    confidence: float


async def begin_run(
    backend: Any,
    *,
    triggered_by: str = "cron",
    window_hours: int = 168,
    cluster_min_size: int = 3,
    config: Optional[dict] = None,
    namespace: Optional[str] = None,
) -> str:
    """Open a new MORPHEUS run row and return its UUID as a string.

    Item 11a of the 12-item ABC migration: this function now routes
    through ``backend.morpheus.begin_run`` rather than raw asyncpg.
    The behaviour is identical to the pre-11a path — the row opens
    with ``status='running'`` so an inspector polling
    ``/v1/morpheus/runs`` sees the dream in flight — and the
    backend's ``MorpheusRepository.begin_run`` impl runs the same
    INSERT statement on every hive backend (Postgres / SQLite /
    MySQL / MariaDB / Oracle / Db2).

    Caller is responsible for advancing the row through phases via
    set_phase() and finalising via finish_run() (or fail_run() on
    exception). ``namespace``, when set, scopes the run to memories
    with that ``namespace`` value. NULL = "all namespaces" (the
    default — matches the historical behavior before per-namespace
    scoping).
    """
    async with backend.transactional() as tx:
        run_id = await backend.morpheus.begin_run(
            tx,
            triggered_by=triggered_by,
            window_hours=window_hours,
            cluster_min_size=cluster_min_size,
            config=config,
            namespace=namespace,
        )
    logger.info(
        "[MORPHEUS] run %s opened (window=%dh, triggered_by=%s, namespace=%s)",
        run_id,
        window_hours,
        triggered_by,
        namespace or "<all>",
    )
    return run_id


async def set_phase(backend: Any, run_id: str, phase: str) -> None:
    """Stamp ``morpheus_runs.phase`` with the current phase name.

    Item 11a of the 12-item ABC migration: this function routes through
    ``backend.morpheus.set_phase``. Same behaviour as the pre-11a
    raw-asyncpg path on every hive backend.
    """
    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.set_phase(tx, run_id, phase)
    logger.info("[MORPHEUS] run %s → phase=%s", run_id, phase)


async def update_counters(
    backend: Any,
    run_id: str,
    *,
    memories_scanned: Optional[int] = None,
    clusters_found: Optional[int] = None,
    summaries_created: Optional[int] = None,
    memories_consolidated: Optional[int] = None,
    clusters_consolidated: Optional[int] = None,
    triples_extracted: Optional[int] = None,
    memories_processed_for_extraction: Optional[int] = None,
) -> None:
    """Bump counters as phases finish. Pass only the fields to update.

    Item 11a of the 12-item ABC migration: this function routes through
    ``backend.morpheus.update_counters`` with the same partial-update
    semantic — only the kwargs explicitly passed are written.
    """
    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.update_counters(
            tx,
            run_id,
            memories_scanned=memories_scanned,
            clusters_found=clusters_found,
            summaries_created=summaries_created,
            memories_consolidated=memories_consolidated,
            clusters_consolidated=clusters_consolidated,
            triples_extracted=triples_extracted,
            memories_processed_for_extraction=memories_processed_for_extraction,
        )


async def increment_extract_counters(
    conn_or_backend: Any,
    run_id: str | None = None,
    *,
    triples_extracted: int | None = None,
    memories_processed: int | None = None,
    tx: Any | None = None,
) -> None:
    """Increment extract counters as each source memory commits.

    Item 11a of the 12-item ABC migration — two call shapes:

    * **ABC form** ``increment_extract_counters(backend, run_id, *,
      triples_extracted=…, memories_processed=…)``: opens a
      ``backend.transactional()`` block and routes through
      ``backend.morpheus.increment_extract_counters``.

    * **Legacy conn form** ``increment_extract_counters(conn, run_id,
      *, triples_extracted=…, memories_processed=…)``: the EXTRACT
      phase opens an ``asyncpg.Connection.transaction()`` for its
      per-memory mutation block and needs the counter increment to
      land inside that same transaction. The conn form keeps the
      legacy raw-asyncpg semantics so the counter commit/rollback
      stays atomic with the kg_triples inserts + ``triples_extracted_at``
      stamps.

    The legacy conn form is the one used by ``phase_extract`` — the
    phase function still drives raw asyncpg (per-row tagging,
    vector column reads — out of scope for item 11a) and we don't
    want to break that atomicity by forcing an outer backend
    transaction wrapper. Once phase_extract itself migrates (item
    11b/11c), the conn form can be deleted.
    """
    # Legacy conn shape — ``conn_or_backend`` lacks ``.morpheus`` and the
    # caller is inside an existing ``conn.transaction()`` block.
    if not hasattr(conn_or_backend, "morpheus"):
        conn = conn_or_backend
        await conn.execute(
            """
            UPDATE morpheus_runs
               SET triples_extracted = COALESCE(triples_extracted, 0) + $2,
                   memories_processed_for_extraction =
                       COALESCE(memories_processed_for_extraction, 0) + $3
             WHERE id = $1::uuid
            """,
            run_id,
            int(triples_extracted or 0),
            int(memories_processed or 0),
        )
        return
    # ABC form.
    backend = conn_or_backend
    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.increment_extract_counters(
            tx,
            run_id,
            triples_extracted=int(triples_extracted or 0),
            memories_processed=int(memories_processed or 0),
        )


async def finish_run(backend: Any, run_id: str) -> None:
    """Mark the run ``status='success'`` and stamp ``finished_at``.

    Item 11a of the 12-item ABC migration: this function routes
    through ``backend.morpheus.finish_run``. Same behaviour as the
    pre-11a raw-asyncpg path on every hive backend.
    """
    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.finish_run(tx, run_id)
    logger.info("[MORPHEUS] run %s finished SUCCESS", run_id)


async def fail_run(backend: Any, run_id: str, error: str) -> None:
    """Mark the run ``status='failed'`` and stamp ``finished_at + error``.

    Item 11a of the 12-item ABC migration: this function routes
    through ``backend.morpheus.fail_run``. Same behaviour as the
    pre-11a raw-asyncpg path on every hive backend.
    """
    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.fail_run(tx, run_id, error)
    logger.warning("[MORPHEUS] run %s finished FAILED: %s", run_id, error[:200])


async def sweep_orphan_runs(
    backend: Any,
    *,
    max_age_hours: Optional[float] = None,
) -> int:
    """Fail MORPHEUS runs stranded in status='running' past the timeout.

    Mirrors the compression worker contest stale-running sweep: this is a
    best-effort reclaim path for workers or API triggers that crashed after a
    run row opened but before any terminal status was recorded.

    Item 11a of the 12-item ABC migration: this function routes through
    ``backend.morpheus.sweep_orphan_runs`` with the same
    ``orphan_timeout_sweep`` error marker. Same semantics on every
    hive backend — rows whose ``started_at`` is older than
    ``threshold_hours`` ago are flipped to ``failed``.
    """
    threshold_hours = _orphan_timeout_hours(max_age_hours)
    # The sweep is the operator recovery path and names no single run, so it
    # takes a plain transaction: it must be able to record a terminal state
    # for a run whose lease was lost, which a lease fence would refuse.
    async with backend.transactional() as tx:
        rows = await backend.morpheus.sweep_orphan_runs(
            tx,
            threshold_hours=float(threshold_hours),
        )
    for row in rows:
        # ``Row`` is a backend-neutral protocol — for postgres it's
        # asyncpg.Record (dict-like), for SQLite it's our row dict,
        # for MySQL/Oracle/Db2 the impls return dict-shaped rows.
        # Fall back to attribute access in case a backend returns a
        # tuple-shaped row.
        row_id = row.get("id") if hasattr(row, "get") else row[0]
        row_started = row.get("started_at") if hasattr(row, "get") else row[1]
        logger.info(
            "[MORPHEUS] orphan timeout sweep marked run %s failed (started_at=%s, max_age_hours=%.2f)",
            row_id,
            row_started,
            threshold_hours,
        )
    return len(rows)


async def rollback_run(
    backend: Any,
    run_id: str,
    *,
    requested_by: str = "morpheus_rollback",
) -> Tuple[int, int]:
    """Undo every memory mutation tagged with this run and roll it back.

    Returns ``(memories_deleted, run_rows_updated)``.

    Item 11a of the 12-item ABC migration: this function routes through
    ``backend.morpheus.rollback_run``. The full sequence (kg_triples
    delete + memory restore + deletion-log audit + synthesised-memory
    delete + run-row flip) runs inside the caller's transaction on
    every hive backend; each per-backend impl decomposes the Postgres
    multi-CTE pattern into portable sequential statements so a partial
    rollback cannot leak.

    Synthesis rows are run-created and still deleted. Consolidated
    originals are restored in place from their metadata audit before
    that delete runs, so rollback never hard-deletes user memories.

    A live, unexpired execution lease refuses the rollback with
    :class:`~mnemos.persistence.morpheus_queue.MorpheusExecutionActive`
    (the API answers 409), so a running worker cannot keep writing after
    its work was undone. The lease is part of the queued-execution
    contract; engines without it have no live worker to fence off.

    The guard and the rollback share one transaction, and the guard locks
    the run and lease rows on engines with real row locks, so a concurrent
    claim cannot take the execution slot between the check and the rollback
    that follows it. A worker still holding the lease cannot roll itself
    back: the guard refuses exactly as it would for an operator, and the
    worker's own writes are fenced separately.
    """
    try:
        UUID(run_id)
    except (ValueError, TypeError):
        raise ValueError(f"invalid run_id: {run_id!r}")
    async with backend.transactional() as tx:
        queue_enabled = _queue_enabled(backend)
        lease_rollback = getattr(backend, "supports_morpheus_lease_rollback", False)
        if queue_enabled or lease_rollback:
            blocked = (
                await backend.morpheus.rollback_blocked_by_lease(tx, run_id)
                if queue_enabled
                else await backend.morpheus.rollback_blocked_by_live_lease(tx, run_id)
            )
            if blocked:
                execution_active_error = (
                    AdvisoryExecutionActive if lease_rollback and not queue_enabled else MorpheusExecutionActive
                )
                raise execution_active_error(
                    f"MORPHEUS run {run_id} is executing under a live lease; retry rollback after it finishes"
                )
        n_deleted, n_run = await backend.morpheus.rollback_run(
            tx,
            run_id,
            requested_by=requested_by,
        )
    return int(n_deleted), int(n_run)


# ── Phases ────────────────────────────────────────────────────────────────────
#
# Each phase function below carries out one stage of the REPLAY →
# CLUSTER → optional CONSOLIDATE → SYNTHESISE → COMMIT pipeline. Every
# memory the run creates or mutates is tagged with its ``morpheus_run_id``
# so rollback can remain scoped to the run and ``morpheus_runs`` stays
# authoritative for what the run did.


async def phase_replay(pool: asyncpg.Pool, run_id: str) -> int:
    """Scan memories from the run's window. Returns count scanned.

    When the run has `namespace` set, the scan is scoped to memories
    with that namespace; NULL means "all namespaces".

    Item 11d of the 12-item ABC migration: this is a count-only query,
    with no embedding or pgvector reads.  It is dispatched through
    ``backend.morpheus.replay_scan_count`` so the backend owns the
    placeholder and ``IS DISTINCT FROM`` dialect differences.  ``pool``
    remains a backwards-compatible parameter until the later raw-SQL
    MORPHEUS phases are migrated; it is not dereferenced here.
    """
    _ = pool  # backwards-compat: phase-chain callers still pass a pool.
    backend = _get_backend()
    async with run_tx(backend, run_id=run_id) as tx:
        n = await backend.morpheus.replay_scan_count(tx, run_id=run_id)
    await update_counters(backend, run_id, memories_scanned=int(n or 0))
    return int(n or 0)


async def _candidate_spaces(backend: Any, tx: Any, ctx: Any) -> dict[str, str | None]:
    """The vector space of each candidate, for keeping clusters inside one space.

    Vectors without a recorded model are taken to share the only recorded
    space when there is just one; when there are several they are kept to
    themselves.
    """
    fetch = getattr(getattr(backend, "memories", None), "fetch_embedding_models", None)
    if ctx is None or fetch is None:
        return {}
    ids = [memory_id for memory_id, _ in ctx.candidates]
    records = await fetch(tx, ids)
    known = {str(memory_id): record.get("vector_space") for memory_id, record in records.items()}
    recorded = {space for space in known.values() if space}
    if len(recorded) <= 1:
        return {}
    logger.warning("[MORPHEUS] candidates come from %d embedding models; clustering each on its own", len(recorded))
    return {memory_id: known.get(str(memory_id)) for memory_id in ids}


async def phase_cluster(pool: asyncpg.Pool, run_id: str) -> int:
    """Cosine-cluster the replayed memories. Returns cluster count.

    Single-pass online clustering: walk memories in created order, for
    each one find the existing cluster whose centroid has the highest
    cosine similarity; if >= threshold add and update the centroid as
    a running mean, else open a new cluster. Filter clusters smaller
    than the run's cluster_min_size before persisting.

    Threshold default 0.85, override via MNEMOS_MORPHEUS_CLUSTER_THRESHOLD.

    Surviving clusters are serialized into morpheus_runs.config under
    key "clusters" so phase_synthesise can consume them without a
    separate table.

    Item 11b of the 12-item ABC migration: the run-row + candidate
    query and the cluster-payload write are now dispatched through
    ``backend.morpheus.fetch_cluster_candidates`` and
    ``backend.morpheus.merge_run_config`` so the runner no longer
    speaks Postgres-specific pgvector ``embedding::text`` casts,
    ``IS DISTINCT FROM`` (Oracle/DB2 dialect mismatch), or Postgres
    ``jsonb_build_object`` merge. The ``pool`` argument is kept on
    the signature for backwards compatibility with existing test
    fixtures, but the runner no longer calls ``pool.acquire()``
    directly — the backend's transactional context owns the SQL.

    The clustering algorithm and ``_cosine_similarities`` helper
    are untouched — this is a pure plumbing change. Candidates
    are pre-materialised to ``list[float]`` by
    :meth:`MorpheusRepository.fetch_cluster_candidates` so the
    per-row ``_parse_pgvector`` text-cast dance disappears.
    """
    morpheus_settings = get_settings().morpheus
    threshold = morpheus_settings.cluster_threshold
    max_input_count = morpheus_settings.cluster_max_input_count
    _ = pool  # backwards-compat: pre-11b callers passed an asyncpg.Pool;
    # post-11b the runner goes through ``backend.morpheus.*`` instead
    # and ``pool`` is unused. ``_ = pool`` silences the linter without
    # touching the signature (test fixtures still pass a Pool shape).

    backend = _get_backend()
    async with run_tx(backend, run_id=run_id) as tx:
        ctx = await backend.morpheus.fetch_cluster_candidates(
            tx,
            run_id=run_id,
            max_input_count=int(max_input_count),
        )
        spaces = await _candidate_spaces(backend, tx, ctx)
    if ctx is None:
        await update_counters(backend, run_id, clusters_found=0)
        return 0
    min_size = int(ctx.cluster_min_size)

    clusters: List[dict] = []  # [{"centroid": ndarray, "members": [memory_ids]}]
    rows_seen = 0

    for memory_id, vec_list in ctx.candidates:
        rows_seen += 1
        vec = np.asarray(vec_list, dtype=np.float32)
        space = spaces.get(memory_id)
        # Only clusters of the same model's vectors are comparable.
        comparable = [cl for cl in clusters if cl["space"] == space]
        if not comparable:
            clusters.append({"centroid": vec.copy(), "members": [memory_id], "space": space})
            continue
        scores = _cosine_similarities(vec, [cl["centroid"] for cl in comparable])
        best_idx = -1
        best_sim = -1.0
        for i, sim in enumerate(scores):
            if sim > best_sim:
                best_sim = sim
                best_idx = i
        if best_idx >= 0 and best_sim >= threshold:
            cl = comparable[best_idx]
            n = len(cl["members"])
            # Running mean update of the centroid (not the more accurate
            # but more expensive per-step recompute — clusters are small).
            cl["centroid"] = (cl["centroid"] * n + vec) / (n + 1)
            cl["members"].append(memory_id)
        else:
            clusters.append({"centroid": vec.copy(), "members": [memory_id], "space": space})

    if rows_seen == 0:
        await update_counters(backend, run_id, clusters_found=0)
        return 0

    surviving = [c for c in clusters if len(c["members"]) >= min_size]
    cluster_payload = [{"cluster_id": i, "member_memory_ids": c["members"]} for i, c in enumerate(surviving)]

    async with run_tx(backend, run_id=run_id) as tx:
        await backend.morpheus.merge_run_config(
            tx,
            run_id,
            patch={"clusters": cluster_payload},
        )

    n_clusters = len(surviving)
    await update_counters(backend, run_id, clusters_found=n_clusters)
    logger.info(
        "[MORPHEUS] run %s clustered %d memories into %d cluster(s) "
        "(threshold=%.2f, min_size=%d, max_input=%d, dropped %d below min)",
        run_id,
        rows_seen,
        n_clusters,
        threshold,
        min_size,
        max_input_count,
        len(clusters) - n_clusters,
    )
    return n_clusters


async def phase_consolidate(pool: asyncpg.Pool, run_id: str) -> int:
    """Soft-merge duplicate cluster members through the persistence ABC.

    Item 11c moves canonical selection, JSON metadata auditing, idempotent
    member updates, and counter writes into
    :meth:`MorpheusRepository.phase_consolidate`.  The retained ``pool``
    argument is a backwards-compatible runner surface only.
    """
    _ = pool
    backend = _get_backend()
    async with run_tx(backend, run_id=run_id) as tx:
        result = await backend.morpheus.phase_consolidate(
            tx,
            run_id=run_id,
            consolidated_permission_mode=_CONSOLIDATED_PERMISSION_MODE,
        )
        if result is not None:
            for mem in result.changed_memories:
                await _write_morpheus_audit_entry(
                    backend, tx, op="update", memory_id=mem.id, writer_id="morpheus_runner"
                )
    if result is None:
        return 0
    logger.info(
        "[MORPHEUS] run %s consolidated %d memor%s across %d cluster(s)",
        run_id,
        result.memories_consolidated,
        "y" if result.memories_consolidated == 1 else "ies",
        result.clusters_consolidated,
    )
    return result.memories_consolidated


def _partition_members_by_owner_namespace(
    members: tuple[Any, ...],
) -> list[tuple[Any, list[Any]]]:
    """Split a cluster's members into per-(owner_id, namespace) sub-groups.

    F01 (MORPHEUS cross-owner privacy isolation, b5ca7829): each cluster
    produced by ``phase_cluster`` is split into per-(owner_id, namespace)
    sub-clusters before synthesis. The synthesized memory is owned by
    the unanimous owner_id of its sub-cluster, so the new
    ``morpheus_local`` summary can never expose another owner’s content
    under a different owner’s access envelope. The run’s
    ``cluster_min_size`` was already enforced at CLUSTER time and is
    not re-applied here: a sub-cluster of size 1 is a legitimate
    synthesis target (consolidation may have reduced a cluster to one
    visible member). Members with a missing owner_id fall back to the
    sentinel ``"default"`` ONLY when every member is owner-less, which
    is the unreachable defensive path (in practice
    ``eligible_for_morpheus`` already rejects NULL owner memories
    upstream, so the pre-F01 ``"default"`` fallback that hid
    cross-owner leakage cannot reappear).
    """
    grouped: dict[tuple[Any, Any], list[Any]] = {}
    for member in members:
        key = (getattr(member, "owner_id", None), getattr(member, "namespace", None))
        grouped.setdefault(key, []).append(member)
    return [(key, group) for key, group in grouped.items()]


async def phase_synthesise(pool: asyncpg.Pool, run_id: str) -> int:
    """Generate one summary memory per persisted cluster.

    Item 11c materialises cluster members through
    ``phase_synthesise_load``, closes that read transaction, performs any
    provider call, then stores each append-only summary in a fresh short
    transaction.  No LLM latency is held inside a database transaction.
    """
    _ = pool
    use_llm = get_settings().morpheus.use_llm
    backend = _get_backend()
    async with run_tx(backend, run_id=run_id) as tx:
        loaded = await backend.morpheus.phase_synthesise_load(tx, run_id=run_id)
    if loaded is None:
        await update_counters(backend, run_id, summaries_created=0)
        return 0
    cluster_min_size, clusters = loaded
    if not clusters:
        await update_counters(backend, run_id, summaries_created=0)
        return 0

    n_created = 0
    for cluster in clusters:
        sub_clusters = _partition_members_by_owner_namespace(cluster.members)
        for (_owner_key, _ns_key), members in sub_clusters:
            visible_members = list(members)
            summary = await _synthesise_cluster_summary(
                [member.content for member in visible_members],
                use_llm=use_llm,
            )
            if not summary:
                continue
            # After partitioning, every member in ``visible_members``
            # shares the same (owner_id, namespace). Use those values
            # directly — no more ``_majority`` on owner/namespace.
            # Fallback to "default" ONLY if all members have a missing
            # owner_id AND a missing namespace, which would mean the
            # source memories were wiped between CLUSTER and SYNTHESISE
            # (defensive; in practice ``eligible_for_morpheus`` rejects
            # NULL owner memories upstream so this branch is unreachable).
            owner_id = visible_members[0].owner_id or "default"
            namespace = visible_members[0].namespace or "default"
            category = _majority([member.category for member in visible_members])
            visible_member_ids = [member.id for member in visible_members]
            metadata = {
                "morpheus_run_id": run_id,
                "cluster_id": str(cluster.cluster_id),
                "member_count": len(visible_member_ids),
                "synthesis_mode": "llm" if use_llm else "extractive",
                "isolation": "per_owner_namespace",  # F01 audit trail
            }
            async with run_tx(backend, run_id=run_id) as tx:
                memory_id = new_memory_id()
                await backend.morpheus.phase_synthesise_store(
                    tx,
                    memory_id=memory_id,
                    content=summary,
                    category=category,
                    owner_id=owner_id,
                    namespace=namespace,
                    run_id=run_id,
                    source_memory_ids=visible_member_ids,
                    metadata=metadata,
                )
                # Audit write for the synthesised memory creation.
                # This mirrors the MPF/CHARON import audit contract.
                await _write_morpheus_audit_entry(
                    backend,
                    tx,
                    op="create",
                    memory_id=memory_id,
                    writer_id=owner_id,
                )
            n_created += 1

    await update_counters(backend, run_id, summaries_created=n_created)
    logger.info(
        "[MORPHEUS] run %s synthesised %d summary memor%s (mode=%s, isolation=per_owner_namespace, min_size=%d)",
        run_id,
        n_created,
        "y" if n_created == 1 else "ies",
        "llm" if use_llm else "extractive",
        int(cluster_min_size),
    )
    return n_created


async def phase_extract(pool: asyncpg.Pool, run_id: str) -> int:
    """Extract latent KG triples using transactional repository stages.

    Candidate reads, retry upserts, source claiming, triple inserts, and
    counters are backend-owned as of item 11c.  Extraction and verification
    calls remain outside transactions; one source's successful database
    effects still commit atomically. An active deletion fence skips only
    its fenced candidate; an unavailable fence remains retryable.
    """
    _ = pool
    settings = get_settings().morpheus
    min_chars = max(0, int(settings.extract_min_chars))
    max_input_count = settings.extract_max_input_count
    max_failures = settings.extract_max_failures
    backend = _get_backend()
    async with run_tx(backend, run_id=run_id) as tx:
        batch = await backend.morpheus.phase_extract_load(
            tx,
            run_id=run_id,
            min_chars=min_chars,
            max_input_count=max_input_count,
        )
    if batch is None or not _extract_enabled(batch.config):
        await update_counters(
            backend,
            run_id,
            triples_extracted=0,
            memories_processed_for_extraction=0,
        )
        return 0

    candidates = batch.candidates
    verify = _extract_verify_enabled(batch.config)
    if len(candidates) >= max_input_count:
        logger.warning(
            "[MORPHEUS] run %s extracted from only the first %d candidate(s) "
            "in the window (MNEMOS_MORPHEUS_EXTRACT_MAX_INPUT_COUNT); the "
            "remaining backlog is picked up by subsequent runs",
            run_id,
            max_input_count,
        )

    memories_processed = 0
    triples_extracted = 0
    for candidate in candidates:
        try:
            triples = await _extract_triples_from_prose(candidate.verbatim_content)
            if verify and triples:
                triples = await _verify_extracted_triples(
                    candidate.verbatim_content,
                    triples,
                )
        except MorpheusExtractionError as exc:
            async with run_tx(backend, run_id=run_id) as tx:
                failure = await backend.morpheus.phase_extract_failure(
                    tx,
                    memory_id=candidate.id,
                    max_failures=max_failures,
                    error=str(exc),
                )
            if failure is None:
                continue
            if failure.status == "dead_letter":
                logger.error(
                    "[MORPHEUS] extraction dead-lettered memory %s after %d consecutive failures: %s",
                    candidate.id,
                    failure.attempts,
                    exc,
                )
            else:
                logger.warning(
                    "[MORPHEUS] extraction failed for memory %s (attempt %d/%d); leaving it retryable: %s",
                    candidate.id,
                    failure.attempts,
                    max_failures,
                    exc,
                )
            continue

        stored = [
            (
                _new_kg_triple_id(),
                triple.subject,
                triple.predicate,
                triple.object,
                triple.confidence,
            )
            for triple in triples
        ]
        async with run_tx(backend, run_id=run_id) as tx:
            if stored:
                try:
                    await assert_no_active_deletion(
                        backend, owner_id=candidate.owner_id, namespace=candidate.namespace, tx=tx
                    )
                except DeletionFenceUnavailable:
                    logger.warning(
                        "[MORPHEUS] deletion scope unavailable for memory %s (scope %s/%s); skipping candidate",
                        candidate.id,
                        candidate.owner_id,
                        candidate.namespace,
                    )
                    continue
                except HTTPException as exc:
                    if exc.status_code == 409:
                        logger.info(
                            "[MORPHEUS] deletion fence active for memory %s (scope %s/%s); skipping candidate",
                            candidate.id,
                            candidate.owner_id,
                            candidate.namespace,
                        )
                        continue
                    raise
            claimed = await backend.morpheus.phase_extract_store(
                tx,
                run_id=run_id,
                candidate=candidate,
                triples=stored,
            )
        if not claimed:
            continue
        memories_processed += 1
        triples_extracted += len(triples)

    logger.info(
        "[MORPHEUS] run %s extracted %d KG triple(s) from %d prose memor%s",
        run_id,
        triples_extracted,
        memories_processed,
        "y" if memories_processed == 1 else "ies",
    )
    return triples_extracted


def _new_kg_triple_id() -> str:
    try:
        from mnemos.core import ids as _ids

        factory = getattr(_ids, "new_kg_triple_id", None)
        if callable(factory):
            return str(factory())
    except Exception:
        pass
    return str(uuid4())


async def _extract_triples_from_prose(verbatim_content: str) -> list[ExtractedTriple]:
    settings = get_settings().morpheus
    prompt = (
        "Extract latent knowledge-graph triples from the prose memory below.\n"
        "Return ONLY strict JSON: an array of objects with exactly these keys: "
        "subject, predicate, object, confidence.\n"
        "Rules: subject, predicate, and object must be non-empty strings; "
        "confidence must be a number from 0 to 1; include only triples directly "
        "supported by the memory; do not include commentary, markdown, or code fences.\n\n"
        "Memory:\n"
        '"""\n'
        f"{verbatim_content}\n"
        '"""'
    )
    raw = await _call_morpheus_muse(
        prompt,
        muse=settings.extract_muse,
        task_type="kg_extraction",
        timeout=120,
    )
    parsed = _json_array(raw)
    if parsed is None:
        raise MorpheusExtractionError("extract provider returned no valid JSON array")
    triples = [_validated_triple(item) for item in parsed]
    if any(triple is None for triple in triples):
        raise MorpheusExtractionError("extract provider returned malformed triple entries")
    return [triple for triple in triples if triple is not None]


async def _verify_extracted_triples(
    verbatim_content: str,
    triples: list[ExtractedTriple],
) -> list[ExtractedTriple]:
    if not triples:
        return []
    settings = get_settings().morpheus
    min_confidence = float(settings.extract_min_confidence)
    payload = [
        {
            "index": idx,
            "subject": triple.subject,
            "predicate": triple.predicate,
            "object": triple.object,
            "confidence": triple.confidence,
        }
        for idx, triple in enumerate(triples)
    ]
    prompt = (
        "Verify whether each proposed knowledge-graph triple is directly supported "
        "by the prose memory. Return ONLY strict JSON: an array of objects with "
        "index and confidence keys. Confidence must be a number from 0 to 1. "
        "Do not include commentary, markdown, or code fences.\n\n"
        "Memory:\n"
        '"""\n'
        f"{verbatim_content}\n"
        '"""\n\n'
        "Triples:\n"
        f"{json.dumps(payload, ensure_ascii=False)}"
    )
    raw = await _call_morpheus_muse(
        prompt,
        muse=settings.extract_verifier,
        task_type="kg_extraction_verification",
        timeout=180,
    )
    parsed = _json_array(raw)
    if not parsed:
        raise MorpheusExtractionError("extract verifier returned no valid decisions")
    verified_confidences = _parse_verifier_confidences(parsed, len(triples))
    if len(verified_confidences) != len(parsed) or set(verified_confidences) != set(range(len(triples))):
        raise MorpheusExtractionError("extract verifier returned malformed or incomplete decisions")
    out: list[ExtractedTriple] = []
    for idx, triple in enumerate(triples):
        confidence = verified_confidences.get(idx, triple.confidence)
        if confidence >= min_confidence:
            out.append(replace(triple, confidence=confidence))
    return out


async def _call_morpheus_muse(
    prompt: str,
    *,
    muse: str,
    task_type: str,
    timeout: int,
) -> str | None:
    if not is_extra_installed("graeae"):
        return None
    try:
        from mnemos.domain.graeae.engine import get_graeae_engine

        engine = get_graeae_engine()
        result = await engine.consult(
            prompt=prompt,
            task_type=task_type,
            timeout=timeout,
            selection=_morpheus_muse_selection(engine, muse),
            mode="single",
        )
        consensus = result.get("consensus_response")
        if isinstance(consensus, str) and consensus.strip():
            return consensus.strip()
        for response in (result.get("all_responses") or {}).values():
            if response.get("status") in {"success", "ok"} and response.get("response_text"):
                return str(response["response_text"]).strip()
    except Exception as exc:  # pragma: no cover - defensive around external LLMs
        logger.warning("[MORPHEUS] extract muse call failed: %s", exc)
    return None


def _morpheus_muse_selection(engine: Any, muse: str) -> Optional[dict[str, Optional[str]]]:
    muse = str(muse or "").strip()
    if not muse or muse == "auto":
        return None
    providers = getattr(engine, "providers", {}) or {}
    if muse in providers:
        return {muse: None}
    for provider_name, cfg in providers.items():
        if str(cfg.get("model") or "") == muse:
            return {provider_name: muse}

    from mnemos.core.provider_registry import GRAEAE_REGISTRY_MAP

    registry_to_graeae = {cfg["registry_provider"]: name for name, cfg in GRAEAE_REGISTRY_MAP.items()}
    provider_name = registry_to_graeae.get(muse)
    if provider_name in providers:
        return {provider_name: None}

    logger.warning(
        "[MORPHEUS] configured muse %r is not in the GRAEAE provider map; falling back to single best available muse",
        muse,
    )
    return None


def _parse_extracted_triples(raw: object) -> list[ExtractedTriple]:
    parsed = _json_array(raw)
    if parsed is None:
        return []
    triples: list[ExtractedTriple] = []
    for item in parsed:
        triple = _validated_triple(item)
        if triple is not None:
            triples.append(triple)
    return triples


def _parse_verifier_confidences(raw: object, n_triples: int) -> dict[int, float]:
    parsed = _json_array(raw)
    if parsed is None:
        return {}
    confidences: dict[int, float] = {}
    for fallback_idx, item in enumerate(parsed):
        if isinstance(item, dict):
            raw_idx = item.get("index", fallback_idx)
            raw_confidence = item.get("confidence")
        else:
            raw_idx = fallback_idx
            raw_confidence = item
        if isinstance(raw_idx, bool) or not isinstance(raw_idx, int) or not 0 <= raw_idx < n_triples:
            continue
        confidence = _validated_confidence(raw_confidence)
        if confidence is None:
            continue
        confidences[raw_idx] = confidence
    return confidences


def _json_array(raw: object) -> Optional[list]:
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
    else:
        parsed = raw
    return parsed if isinstance(parsed, list) else None


def _validated_triple(item: object) -> Optional[ExtractedTriple]:
    if not isinstance(item, dict):
        return None
    required = {"subject", "predicate", "object", "confidence"}
    if not required.issubset(item):
        return None
    subject = _validated_text(item.get("subject"))
    predicate = _validated_text(item.get("predicate"))
    obj = _validated_text(item.get("object"))
    confidence = _validated_confidence(item.get("confidence"))
    if subject is None or predicate is None or obj is None or confidence is None:
        return None
    return ExtractedTriple(
        subject=subject,
        predicate=predicate,
        object=obj,
        confidence=confidence,
    )


def _validated_text(value: object) -> Optional[str]:
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


def _validated_confidence(value: object) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    confidence = float(value)
    if not math.isfinite(confidence) or not 0.0 <= confidence <= 1.0:
        return None
    return confidence


def _majority(values: List[str]) -> Optional[str]:
    """Return the most-common value, breaking ties by first occurrence.
    Returns None for empty input."""
    if not values:
        return None
    counts: dict = {}
    first_seen: dict = {}
    for i, v in enumerate(values):
        counts[v] = counts.get(v, 0) + 1
        first_seen.setdefault(v, i)
    return max(counts, key=lambda v: (counts[v], -first_seen[v]))


def _first_sentence(text: str) -> str:
    """Best-effort first sentence: up to first '. ', '\\n', or '. ' at EOL.
    Falls back to the first 200 chars if no terminator found."""
    if not text:
        return ""
    text = text.strip()
    if text.startswith("[BEGIN UNTRUSTED MEMORY DATA"):
        text = text.split("]", 1)[-1].strip()
    for sep in (". ", ".\n", "\n\n", "\n"):
        idx = text.find(sep)
        if idx > 0:
            return text[:idx].strip().rstrip(".")
    if text.endswith("."):
        return text[:-1]
    return text[:200].strip()


def _distinct_contents(contents: List[str]) -> List[str]:
    """Drop members whose text repeats an earlier member (whitespace and case ignored)."""
    seen: set[str] = set()
    distinct: List[str] = []
    for content in contents:
        key = " ".join((content or "").casefold().split())
        if not key or key in seen:
            continue
        seen.add(key)
        distinct.append(content)
    return distinct


async def _synthesise_cluster_summary(contents: List[str], *, use_llm: bool) -> str:
    """Generate a summary string from a cluster's member memory contents.

    Default extractive mode: first sentence of each member, bulleted.
    Predictable, zero LLM cost, fine for tests + casual deployments.

    LLM mode (MNEMOS_MORPHEUS_USE_LLM=true): one GRAEAE consultation
    per cluster, take the first ok response or the consensus. Falls
    back to extractive on any error so a dream still produces output.
    """
    if not contents:
        return ""
    member_count = len(contents)
    contents = _distinct_contents(contents)
    if member_count > 1 and len(contents) < 2:
        # Near-duplicates of one memory carry no new information; a summary of them is noise.
        return ""
    if not use_llm:
        seen_bullets: set[str] = set()
        bullets = []
        for content in contents:
            sentence = _first_sentence(content)
            key = " ".join(sentence.casefold().split())
            if not key or key in seen_bullets:
                continue
            seen_bullets.add(key)
            bullets.append(f"• {sentence}")
        if not bullets or (member_count > 1 and len(bullets) < 2):
            return ""
        return (
            "MORPHEUS synthesis (extractive — first sentence of each "
            f"member of this {len(bullets)}-point cluster):\n\n" + "\n".join(bullets)
        )
    if not is_extra_installed("graeae"):
        return await _synthesise_cluster_summary(contents, use_llm=False)
    try:
        from mnemos.domain.graeae.engine import get_graeae_engine

        engine = get_graeae_engine()
        prompt = (
            "You are MORPHEUS, the dream-state of a memory system. "
            "Synthesise the following memory fragments into a single "
            "concise summary memory (3-5 sentences). Preserve identifiers, "
            "names, dates, and code references verbatim. Output ONLY the "
            "summary text — no preamble, no headers, no quoting of the "
            "input.\n\nFragments:\n\n" + "\n\n---\n\n".join(contents)
        )
        result = await engine.consult(prompt=prompt, task_type="summarisation")
        for resp in (result.get("all_responses") or {}).values():
            if resp.get("status") in ("ok", "success") and resp.get("response_text"):
                return str(resp["response_text"]).strip()
        # No usable response — fall through to extractive.
    except Exception as exc:  # pragma: no cover — defensive
        logger.warning(
            "[MORPHEUS] LLM synthesis failed, falling back to extractive: %s",
            exc,
        )
    return await _synthesise_cluster_summary(contents, use_llm=False)


async def run_dream(
    pool: asyncpg.Pool,
    *,
    triggered_by: str = "cron",
    window_hours: int = 168,
    cluster_min_size: int = 3,
    config: Optional[dict] = None,
    namespace: Optional[str] = None,
) -> str:
    """End-to-end MORPHEUS run.

    Returns the run_id whether the run succeeded, failed, or
    short-circuited (zero memories in window). Caller can poll
    /v1/morpheus/runs/{id} for the final state. Exceptions inside
    phases are caught and recorded on the run row; they do not
    propagate to the trigger (cron / API caller / scheduler).

    `namespace`, when set, scopes the run to that tenant's memories.
    """
    try:
        await sweep_orphan_runs(_get_backend())
    except Exception:
        logger.exception("[MORPHEUS] orphan timeout sweep failed; continuing to open run")

    run_id = await begin_run(
        _get_backend(),
        triggered_by=triggered_by,
        window_hours=window_hours,
        cluster_min_size=cluster_min_size,
        config=config,
        namespace=namespace,
    )
    return await execute_existing_run(pool, run_id, config=config)


class LeaseLostError(MorpheusExecutionActive):
    """The run's lease is gone; the run was stopped without further writes.

    A subclass of :class:`~mnemos.persistence.morpheus_queue.MorpheusExecutionActive`
    so a caller that already handles "the run is being executed elsewhere"
    keeps working, while the queue worker can tell a lost fence apart from an
    ordinary phase failure and leave the run's terminal state to whoever
    holds or inspects the lease.
    """


async def execute_existing_run(
    pool: asyncpg.Pool | None,
    run_id: str,
    *,
    config: Optional[dict] = None,
    lease_owner: str | None = None,
    lease_token: str | None = None,
) -> str:
    """Execute an already persisted run (also used by the durable queue).

    ``pool`` is a compatibility argument the phase helpers accept and do not
    dereference: every phase reaches the database through the persistence
    ABC, so the queue worker passes ``None`` instead of reaching into a
    backend's driver pool.

    ``lease_owner``/``lease_token`` are the claim the caller holds. When they
    are given, every transaction this run writes through verifies that claim
    first and aborts with :class:`LeaseLost` once it is no longer live, so a
    worker that cannot renew its lease cannot write run state, counters or
    phase names. The run is then returned to the caller without recording a
    terminal state — see :func:`run_tx`.

    A :class:`LeaseLost` raised while a lease is held is surfaced as
    :class:`LeaseLostError` and is never turned into a ``failed`` run: the
    old owner has no standing to record the outcome, so the run keeps the
    phase it reached for the recovery path to inspect.
    """
    if lease_token is not None and lease_owner is None:
        raise ValueError("lease_token requires lease_owner")
    lease = _ExecutionLease(run_id=run_id, owner=lease_owner, token=lease_token) if lease_token is not None else None
    token = _ACTIVE_LEASE.set(lease)
    try:
        try:
            await set_phase(_get_backend(), run_id, "replay")
            await phase_replay(pool, run_id)
            await set_phase(_get_backend(), run_id, "cluster")
            await phase_cluster(pool, run_id)
            if _consolidate_enabled(config):
                await set_phase(_get_backend(), run_id, "consolidate")
                await phase_consolidate(pool, run_id)
            await set_phase(_get_backend(), run_id, "synthesise")
            await phase_synthesise(pool, run_id)
            if _extract_enabled(config):
                await set_phase(_get_backend(), run_id, "extract")
                await phase_extract(pool, run_id)
            await set_phase(_get_backend(), run_id, "commit")
            await finish_run(_get_backend(), run_id)
        except LeaseLost as exc:
            if lease is None:
                raise
            logger.warning(
                "[MORPHEUS] run %s stopped: this worker no longer holds its lease (%s)",
                run_id,
                exc,
            )
            raise LeaseLostError(f"MORPHEUS run {run_id} lost its lease during execution") from exc
        except Exception as exc:
            logger.exception("[MORPHEUS] run %s failed in phase", run_id)
            await fail_run(_get_backend(), run_id, f"{type(exc).__name__}: {exc}")
    finally:
        _ACTIVE_LEASE.reset(token)
    return run_id
