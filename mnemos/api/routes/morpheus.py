"""MORPHEUS dream-state admin/observability endpoints.

  GET    /v1/morpheus/runs                — list dream runs (newest first)
  GET    /v1/morpheus/runs/{run_id}        — single run details
  POST   /admin/morpheus/runs              — manually trigger a dream
                                             (root only — returns a durable
                                             queued run; poll for completion)
  DELETE /admin/morpheus/runs/{run_id}     — roll back a run by deleting
                                             run-created rows and restoring
                                             tagged in-place mutations
                                             (root only)

Slice 1 shipped the surface. Slice 2 filled in
REPLAY/CLUSTER/SYNTHESISE. Slice 3 adds optional CONSOLIDATE.
Slice 4 adds optional EXTRACT.
"""

from __future__ import annotations

import json
import logging
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from mnemos.api.dependencies import UserContext, require_root
from mnemos.api.routes._postgres_only import (
    _backend_or_503,
    _require_morpheus_backend,
    _require_postgres_backend,
)
from mnemos.core.extras import is_extra_installed, missing_extra_detail

logger = logging.getLogger(__name__)
router = APIRouter(tags=["morpheus"])


class MorpheusRun(BaseModel):
    id: str
    started_at: str
    finished_at: Optional[str] = None
    status: str
    phase: Optional[str] = None
    triggered_by: str
    window_started_at: Optional[str] = None
    window_ended_at: Optional[str] = None
    window_hours: int
    cluster_min_size: int
    memories_scanned: int
    clusters_found: int
    summaries_created: int
    memories_consolidated: int = 0
    clusters_consolidated: int = 0
    triples_extracted: int = 0
    memories_processed_for_extraction: int = 0
    error: Optional[str] = None
    config: dict = Field(default_factory=dict)
    namespace: Optional[str] = None


class MorpheusRunList(BaseModel):
    count: int
    runs: List[MorpheusRun]


class MorpheusTriggerRequest(BaseModel):
    window_hours: int = Field(168, ge=1, le=8760)  # 1h … 1 year
    cluster_min_size: int = Field(3, ge=2, le=100)
    consolidate: bool = Field(
        False,
        description=("Enable the optional CONSOLIDATE phase between CLUSTER and SYNTHESISE for this run."),
    )
    extract: bool = Field(
        False,
        description="Enable the optional EXTRACT phase after SYNTHESISE for this run.",
    )
    extract_verify: bool = Field(
        False,
        description="Use the strong verifier muse to re-score extracted triples.",
    )
    config: dict = Field(default_factory=dict)
    namespace: Optional[str] = Field(
        None,
        description=(
            "Optional tenant scope. When set, the run only considers "
            "memories with this namespace. Default = all namespaces."
        ),
    )


class MorpheusRollbackResponse(BaseModel):
    run_id: str
    memories_deleted: int
    run_status: str = "rolled_back"


class MorpheusCluster(BaseModel):
    cluster_id: int
    member_memory_ids: List[str]
    member_count: int
    synthesised_memory_id: Optional[str] = None


class MorpheusClusterList(BaseModel):
    run_id: str
    count: int
    clusters: List[MorpheusCluster]


def _require_morpheus_installed() -> None:
    if not is_extra_installed("morpheus"):
        raise HTTPException(
            status_code=503,
            detail=missing_extra_detail("morpheus", label="MORPHEUS"),
        )


def _has_advisory_queue(backend) -> bool:
    """Whether ``backend`` is the PostgreSQL pool backend with the advisory-lock queue."""
    return getattr(backend, "_pool", None) is not None


def _execution_active_errors(backend) -> tuple[type[BaseException], ...]:
    """Exception types a blocked rollback raises for this backend.

    ``rollback_run`` raises the queue-module
    :class:`~mnemos.persistence.morpheus_queue.MorpheusExecutionActive` when
    the backend advertises the lease queue contract or lease-rollback support
    (every shipped engine, PostgreSQL included), and the advisory-lock
    :class:`~mnemos.persistence.morpheus_jobs.MorpheusExecutionActive` for
    engines with neither. Both are independent ``RuntimeError`` subclasses, so
    the route collects BOTH rather than probing a private engine predicate:
    whichever class ``rollback_run`` happens to raise still maps to 409.
    """
    from mnemos.persistence.morpheus_jobs import MorpheusExecutionActive as AdvisoryExecutionActive
    from mnemos.persistence.morpheus_queue import MorpheusExecutionActive as QueueExecutionActive

    return (QueueExecutionActive, AdvisoryExecutionActive)


def _iso(value) -> str | None:
    """Render a timestamp column that may be a ``datetime`` or a stored string."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.isoformat()


def _row_to_run(r) -> MorpheusRun:
    keys = r.keys()
    return MorpheusRun(
        id=str(r["id"]),
        started_at=_iso(r["started_at"]) or "",
        finished_at=_iso(r["finished_at"]),
        status=r["status"],
        phase=r["phase"],
        triggered_by=r["triggered_by"],
        window_started_at=_iso(r["window_started_at"]),
        window_ended_at=_iso(r["window_ended_at"]),
        window_hours=r["window_hours"],
        cluster_min_size=r["cluster_min_size"],
        memories_scanned=r["memories_scanned"],
        clusters_found=r["clusters_found"],
        summaries_created=r["summaries_created"],
        memories_consolidated=(r["memories_consolidated"] if "memories_consolidated" in keys else 0),
        clusters_consolidated=(r["clusters_consolidated"] if "clusters_consolidated" in keys else 0),
        triples_extracted=(r["triples_extracted"] if "triples_extracted" in keys else 0),
        memories_processed_for_extraction=(
            r["memories_processed_for_extraction"] if "memories_processed_for_extraction" in keys else 0
        ),
        error=r["error"],
        config=(json.loads(r["config"]) if isinstance(r["config"], str) else dict(r["config"] or {})),
        namespace=r["namespace"] if "namespace" in keys else None,
    )


@router.get("/v1/morpheus/runs", response_model=MorpheusRunList)
async def list_runs(
    limit: int = Query(50, ge=1, le=500),
    status: Optional[str] = Query(None, pattern=r"^(running|success|failed|rolled_back)$"),
    _: UserContext = Depends(require_root),
):
    """List MORPHEUS runs newest-first.

    Operator-only telemetry endpoint. Returned rows can include tenant
    namespaces, configs, errors, and synthesized memory IDs.
    """
    _require_morpheus_installed()
    pg_backend = _require_postgres_backend()
    where = ""
    args: list = []
    if status:
        args.append(status)
        where = f" WHERE status = ${len(args)}"
    args.append(limit)
    sql = (
        "SELECT id, started_at, finished_at, status, phase, triggered_by, "
        "       window_started_at, window_ended_at, window_hours, "
        "       cluster_min_size, memories_scanned, clusters_found, "
        "       summaries_created, memories_consolidated, "
        "       clusters_consolidated, triples_extracted, "
        "       memories_processed_for_extraction, error, config, namespace "
        f"FROM morpheus_runs{where} "
        f"ORDER BY started_at DESC LIMIT ${len(args)}"
    )
    pool_handle = pg_backend._pool
    async with pool_handle.acquire() as conn:
        rows = await conn.fetch(sql, *args)
    return MorpheusRunList(count=len(rows), runs=[_row_to_run(r) for r in rows])


@router.get("/v1/morpheus/runs/{run_id}", response_model=MorpheusRun)
async def get_run(run_id: str, _: UserContext = Depends(require_root)):
    """Return one MORPHEUS run. Operator-only telemetry."""
    from mnemos.persistence.morpheus_queue import queue_served_by

    _require_morpheus_installed()
    candidate = _backend_or_503()
    if queue_served_by(candidate):
        # Lease-queue engines read the run through the repository so the 202
        # returned by the trigger route can be polled.
        return await _load_run(candidate, run_id)
    pg_backend = _require_postgres_backend()
    pool_handle = pg_backend._pool
    async with pool_handle.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, started_at, finished_at, status, phase, triggered_by, "
            "       window_started_at, window_ended_at, window_hours, "
            "       cluster_min_size, memories_scanned, clusters_found, "
            "       summaries_created, memories_consolidated, "
            "       clusters_consolidated, triples_extracted, "
            "       memories_processed_for_extraction, error, config, namespace "
            "FROM morpheus_runs WHERE id=$1::uuid",
            run_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail=f"morpheus run {run_id} not found")
    return _row_to_run(row)


@router.get(
    "/v1/morpheus/runs/{run_id}/clusters",
    response_model=MorpheusClusterList,
)
async def list_clusters(run_id: str, _: UserContext = Depends(require_root)):
    """Read out the cluster grouping a MORPHEUS run produced.

    Operator-only telemetry: cluster members expose raw memory IDs.

    Slice 2's phase_cluster persists clusters to morpheus_runs.config
    under the "clusters" key as a JSONB list of
    {cluster_id, member_memory_ids: [...]}. This endpoint pulls that
    payload and joins it against the synthesised memories so each
    cluster can be inspected with its summary id.

    Returns 404 if the run doesn't exist. Returns an empty list if
    the run never reached the cluster phase or produced zero clusters
    above cluster_min_size.
    """
    _require_morpheus_installed()
    pg_backend = _require_postgres_backend()
    pool_handle = pg_backend._pool
    async with pool_handle.acquire() as conn:
        config_raw = await conn.fetchval(
            "SELECT config FROM morpheus_runs WHERE id=$1::uuid",
            run_id,
        )
        if config_raw is None:
            # Disambiguate "run not found" from "run found, no clusters yet".
            exists = await conn.fetchval(
                "SELECT 1 FROM morpheus_runs WHERE id=$1::uuid",
                run_id,
            )
            if not exists:
                raise HTTPException(
                    status_code=404,
                    detail=f"morpheus run {run_id} not found",
                )
            return MorpheusClusterList(run_id=run_id, count=0, clusters=[])

        # Read synthesised memories for this run so we can attach
        # synthesised_memory_id to each cluster.
        synth_rows = await conn.fetch(
            "SELECT id, source_memories FROM memories "
            "WHERE morpheus_run_id=$1::uuid "
            "  AND provenance='morpheus_local' "
            "  AND deleted_at IS NULL",
            run_id,
        )

    config = config_raw if isinstance(config_raw, dict) else {}
    raw_clusters = config.get("clusters") or []

    # Build a quick lookup: any synthesised memory whose source set
    # exactly matches a cluster's member set is that cluster's summary.
    synth_by_sources: dict = {}
    for sr in synth_rows:
        sources = tuple(sorted(sr["source_memories"] or []))
        if sources:
            synth_by_sources[sources] = sr["id"]

    out: List[MorpheusCluster] = []
    for c in raw_clusters:
        members = list(c.get("member_memory_ids") or [])
        synth_id = synth_by_sources.get(tuple(sorted(members)))
        out.append(
            MorpheusCluster(
                cluster_id=int(c.get("cluster_id", len(out))),
                member_memory_ids=members,
                member_count=len(members),
                synthesised_memory_id=synth_id,
            )
        )
    return MorpheusClusterList(run_id=run_id, count=len(out), clusters=out)


@router.post("/admin/morpheus/runs", response_model=MorpheusRun, status_code=202)
async def trigger_run(
    request: MorpheusTriggerRequest,
    _: UserContext = Depends(require_root),
):
    """Manually trigger a MORPHEUS run.

    Persist the run and return immediately. Poll its URL for phase/status.
    Admission permits one outstanding run per namespace (an all-namespace
    run conflicts with every namespace), at most 16 queued/active runs.
    The queue is served through the lease contract on engines that advertise
    it (SQLite now); PostgreSQL keeps its session-advisory-lock queue path.
    """
    from mnemos.api.persistence_helpers import require_write_allowed
    from mnemos.persistence.morpheus_queue import (
        MorpheusQueue,
        MorpheusQueueConflict,
        MorpheusQueueFull,
        MorpheusQueueUnavailable,
        queue_served_by,
    )

    require_write_allowed()
    _require_morpheus_installed()
    candidate = _backend_or_503()
    if not queue_served_by(candidate) and _has_advisory_queue(candidate):
        return await _trigger_run_advisory(request)
    backend = _require_morpheus_backend()

    run_config = dict(request.config)
    if request.consolidate:
        run_config["consolidate"] = True
    else:
        run_config.setdefault("consolidate", False)
    if request.extract:
        run_config["extract"] = True
    else:
        run_config.setdefault("extract", False)
    if request.extract_verify:
        run_config["extract_verify"] = True
    else:
        run_config.setdefault("extract_verify", False)
    try:
        admission = await MorpheusQueue(backend).admit_run(
            window_hours=request.window_hours,
            cluster_min_size=request.cluster_min_size,
            config=run_config,
            namespace=request.namespace,
        )
    except MorpheusQueueUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except (MorpheusQueueConflict, MorpheusQueueFull) as exc:
        # Both refusals mean "wait for the job that is in the way", so both
        # carry the same retry hint; only the message differs.
        raise HTTPException(status_code=429, detail=str(exc), headers={"Retry-After": "30"}) from exc
    if admission.run_id is None:
        # Defensive: an admitted outcome must name the run it created.
        raise HTTPException(status_code=500, detail="MORPHEUS admission returned no run id")
    return await _load_run(backend, admission.run_id)


async def _trigger_run_advisory(request: MorpheusTriggerRequest) -> MorpheusRun:
    """PostgreSQL admission through the session-advisory-lock queue."""
    pg_backend = _require_postgres_backend()
    from mnemos.persistence.morpheus_jobs import MorpheusQueueFull, MorpheusQueueUnavailable, PostgresMorpheusJobs

    run_config = dict(request.config)
    if request.consolidate:
        run_config["consolidate"] = True
    else:
        run_config.setdefault("consolidate", False)
    if request.extract:
        run_config["extract"] = True
    else:
        run_config.setdefault("extract", False)
    if request.extract_verify:
        run_config["extract_verify"] = True
    else:
        run_config.setdefault("extract_verify", False)
    try:
        run_id = await PostgresMorpheusJobs(pg_backend).enqueue(
            window_hours=request.window_hours,
            cluster_min_size=request.cluster_min_size,
            config=run_config,
            namespace=request.namespace,
        )
    except MorpheusQueueUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except MorpheusQueueFull as exc:
        raise HTTPException(status_code=429, detail=str(exc), headers={"Retry-After": "30"}) from exc
    pool_handle = pg_backend._pool
    async with pool_handle.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, started_at, finished_at, status, phase, triggered_by, "
            "       window_started_at, window_ended_at, window_hours, "
            "       cluster_min_size, memories_scanned, clusters_found, "
            "       summaries_created, memories_consolidated, "
            "       clusters_consolidated, triples_extracted, "
            "       memories_processed_for_extraction, error, config, namespace "
            "FROM morpheus_runs WHERE id=$1::uuid",
            run_id,
        )
    return _row_to_run(row)


async def _load_run(backend, run_id: str) -> MorpheusRun:
    """Read one run row through the repository and shape it for the response."""
    from mnemos.persistence.morpheus_queue import MorpheusQueueUnavailable

    repository = getattr(backend, "morpheus", None)
    loader = getattr(repository, "fetch_run", None)
    if loader is None:
        raise MorpheusQueueUnavailable(f"{type(backend).__name__} cannot read MORPHEUS run rows")
    async with backend.transactional() as tx:
        row = await loader(tx, run_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"morpheus run {run_id} not found")
    return _row_to_run(row)


@router.delete("/admin/morpheus/runs/{run_id}", response_model=MorpheusRollbackResponse)
async def rollback(
    run_id: str,
    user: UserContext = Depends(require_root),
):
    """Roll back a MORPHEUS run.

    Run-created synthesis rows are deleted. Consolidated originals are
    restored in place from their metadata audit. Idempotent: running
    rollback on an already-rolled-back run returns `memories_deleted: 0`
    and leaves the run status at 'rolled_back'. Returns 404 if the
    run_id doesn't exist.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    _require_morpheus_installed()
    from mnemos.persistence.morpheus_queue import queue_served_by

    candidate = _backend_or_503()
    if queue_served_by(candidate) or not _has_advisory_queue(candidate):
        # Lease-queue engines: the live-lease guard reads the lease table the
        # queue wrote, so rollback answers 409 while a worker holds the lease.
        backend = _require_morpheus_backend()
        # ``_load_run`` raises 404 when the run does not exist.
        await _load_run(backend, run_id)
        active_errors = _execution_active_errors(backend)
    else:
        # Pre-lease PostgreSQL fallback: neither the repository lease queue nor
        # ``supports_morpheus_lease_rollback`` applies, so only the
        # session-advisory-lock path is left to fence the rollback.
        backend = _require_postgres_backend()
        pool_handle = backend._pool
        async with pool_handle.acquire() as conn:
            existing = await conn.fetchval("SELECT id FROM morpheus_runs WHERE id=$1::uuid", run_id)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"morpheus run {run_id} not found")
        active_errors = _execution_active_errors(backend)

    try:
        from mnemos.domain.morpheus.runner import rollback_run

        n_deleted, _n_run = await rollback_run(
            backend,
            run_id,
            requested_by=user.user_id,
        )
    except active_errors as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return MorpheusRollbackResponse(run_id=run_id, memories_deleted=n_deleted)
