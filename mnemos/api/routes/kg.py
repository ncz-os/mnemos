"""Knowledge Graph triple endpoints.

v3.1.2 tenancy contract (Tier 3):

  * Every triple carries owner_id + namespace (added to kg_triples in
    migrations_v3_1_2_kg_tenancy.sql).
  * create_triple stamps the authenticated caller's user_id as
    owner_id and their namespace from UserContext.
  * Read endpoints (list, timeline) filter by the caller's owner_id
    so users only see their own triples. Root role bypasses the
    filter for operational access.
  * update and delete verify the caller owns the target row before
    mutating; non-owners get 404 (not 403 — the row is invisible
    to them per the read contract).
"""

import logging
import uuid
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import backend_or_503, require_postgres_pool_or_503
from mnemos.core.security import is_root
from mnemos.domain.models import KGTriple, KGTripleCreate, KGTripleListResponse, KGTripleUpdate

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/kg", tags=["knowledge-graph"])


def _row_to_triple(row) -> KGTriple:
    return KGTriple(
        id=row["id"],
        subject=row["subject"],
        predicate=row["predicate"],
        object=row["object"],
        subject_type=row.get("subject_type"),
        object_type=row.get("object_type"),
        valid_from=row["valid_from"].isoformat() if row["valid_from"] else "",
        valid_until=row["valid_until"].isoformat() if row.get("valid_until") else None,
        memory_id=row.get("memory_id"),
        confidence=row["confidence"],
        created=row["created"].isoformat() if row["created"] else "",
    )


@router.post("/triples", response_model=KGTriple, status_code=201)
async def create_triple(req: KGTripleCreate, user: UserContext = Depends(get_current_user)):
    from mnemos.api.persistence_helpers import assert_scope_not_deleting, require_write_allowed

    require_write_allowed()
    backend = backend_or_503()
    require_postgres_pool_or_503(route_label="POST /v1/kg/triples")
    triple_id = f"kg_{uuid.uuid4().hex[:12]}"

    valid_from = None
    if req.valid_from:
        try:
            valid_from = datetime.fromisoformat(req.valid_from)
        except ValueError:
            raise HTTPException(status_code=422, detail="valid_from must be ISO8601")

    valid_until = None
    if req.valid_until:
        try:
            valid_until = datetime.fromisoformat(req.valid_until)
        except ValueError:
            raise HTTPException(status_code=422, detail="valid_until must be ISO8601")

    # CROSS-T33 deletion fence: a triple written onto a scope whose deletion
    # request is inside its grace window lands with ``deleted_at IS NULL``, the
    # next sweep cannot see it, and the hard-delete phase (which only removes
    # rows already carrying ``deleted_at IS NOT NULL``) skips it — the triple
    # survives while the request is recorded as erased. The probe joins the
    # write's OWN transaction (``tx=conn``), so the fence read and the insert
    # are one unit of work and no confirmation can slip between them. Root
    # keeps the documented tombstone-injection bypass on its own scope.
    async with _lc.get_pool_manager().transactional() as conn:
        await assert_scope_not_deleting(
            backend,
            owner_id=user.user_id,
            namespace=user.namespace,
            tx=conn,
            skip_root_scope=(user.role == "root"),  # own scope by construction: probe is always (user.user_id, user.namespace)
            user_role=user.role,
        )
        if req.memory_id:
            # Cross-tenant memory_id references are rejected: a triple's
            # memory_id must point at a memory the caller can see. We
            # check BOTH owner_id and namespace so a caller can't attach
            # triples across either tenancy boundary.
            mem_row = await conn.fetchrow(
                "SELECT owner_id, namespace FROM memories " "WHERE id=$1 AND deleted_at IS NULL",
                req.memory_id,
            )
            if mem_row is None:
                raise HTTPException(status_code=404, detail=f"memory_id {req.memory_id} not found")
            if not is_root(user) and (mem_row["owner_id"] != user.user_id or mem_row["namespace"] != user.namespace):
                raise HTTPException(status_code=404, detail=f"memory_id {req.memory_id} not found")

        await conn.execute(
            "INSERT INTO kg_triples "
            "(id, subject, predicate, object, subject_type, object_type, "
            " valid_from, valid_until, memory_id, confidence, owner_id, namespace) "
            "VALUES ($1, $2, $3, $4, $5, $6, COALESCE($7, NOW()), $8, $9, $10, $11, $12)",
            triple_id,
            req.subject,
            req.predicate,
            req.object,
            req.subject_type,
            req.object_type,
            valid_from,
            valid_until,
            req.memory_id,
            req.confidence,
            user.user_id,
            user.namespace,
        )
        row = await conn.fetchrow(
            "SELECT id, subject, predicate, object, subject_type, object_type, "
            "valid_from, valid_until, memory_id, confidence, created "
            "FROM kg_triples WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
        )

    return _row_to_triple(row)


@router.get("/triples", response_model=KGTripleListResponse)
async def list_triples(
    subject: Optional[str] = Query(None),
    predicate: Optional[str] = Query(None),
    object: Optional[str] = Query(None),
    subject_type: Optional[str] = Query(None),
    object_type: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    user: UserContext = Depends(get_current_user),
):
    require_postgres_pool_or_503(route_label="GET /v1/kg/triples")

    conditions = ["deleted_at IS NULL"]
    filter_params = []
    idx = 1

    # Tenancy filter: non-root callers are scoped to both their
    # owner_id AND their namespace — the same two-dimensional gate as
    # the memories handlers now apply.
    if not is_root(user):
        conditions.append(f"owner_id=${idx}")
        filter_params.append(user.user_id)
        idx += 1
        conditions.append(f"namespace=${idx}")
        filter_params.append(user.namespace)
        idx += 1

    for col, val in [
        ("subject", subject),
        ("predicate", predicate),
        ("object", object),
        ("subject_type", subject_type),
        ("object_type", object_type),
    ]:
        if val is not None:
            conditions.append(f"{col}=${idx}")
            filter_params.append(val)
            idx += 1

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""

    async with _lc.get_pool_manager().acquire() as conn:
        rows = await conn.fetch(
            f"SELECT id, subject, predicate, object, subject_type, object_type, valid_from, valid_until, memory_id, confidence, created FROM kg_triples {where} ORDER BY created DESC, id ASC "
            f"LIMIT ${idx} OFFSET ${idx + 1}",
            *filter_params,
            limit,
            offset,
        )
        total = await conn.fetchval(
            f"SELECT COUNT(*) FROM kg_triples {where}",
            *filter_params,
        )

    return KGTripleListResponse(count=total, triples=[_row_to_triple(r) for r in rows])


@router.get("/timeline/{subject}", response_model=KGTripleListResponse)
async def get_timeline(
    subject: str, limit: int = Query(100, ge=1, le=1000), user: UserContext = Depends(get_current_user)
):
    """Get all triples for a subject ordered by valid_from (chronological history)."""
    require_postgres_pool_or_503(route_label="GET /v1/kg/timeline/{subject}")
    async with _lc.get_pool_manager().acquire() as conn:
        if is_root(user):
            rows = await conn.fetch(
                "SELECT id, subject, predicate, object, subject_type, object_type, valid_from, valid_until, memory_id, confidence, created FROM kg_triples WHERE subject=$1 AND deleted_at IS NULL ORDER BY valid_from ASC, created ASC, id ASC LIMIT $2",
                subject,
                limit,
            )
        else:
            rows = await conn.fetch(
                "SELECT id, subject, predicate, object, subject_type, object_type, valid_from, valid_until, memory_id, confidence, created FROM kg_triples WHERE subject=$1 AND deleted_at IS NULL AND owner_id=$2 AND namespace=$3 ORDER BY valid_from ASC, created ASC, id ASC LIMIT $4",
                subject,
                user.user_id,
                user.namespace,
                limit,
            )
    return KGTripleListResponse(count=len(rows), triples=[_row_to_triple(r) for r in rows])


@router.patch("/triples/{triple_id}", response_model=KGTriple)
async def update_triple(triple_id: str, req: KGTripleUpdate, user: UserContext = Depends(get_current_user)):
    """Partially update a KG triple. Non-owners see 404 to avoid
    leaking existence of triples they don't own."""
    from mnemos.api.persistence_helpers import assert_scope_not_deleting, require_write_allowed

    require_write_allowed()
    backend = backend_or_503()
    require_postgres_pool_or_503(route_label="PATCH /v1/kg/triples/{triple_id}")
    updates: dict = {}
    for field in ("subject", "predicate", "object", "subject_type", "object_type", "confidence"):
        val = getattr(req, field)
        if val is not None:
            updates[field] = val
    if req.valid_until is not None:
        try:
            updates["valid_until"] = datetime.fromisoformat(req.valid_until)
        except ValueError:
            raise HTTPException(status_code=422, detail="valid_until must be ISO8601")
    if not updates:
        raise HTTPException(status_code=422, detail="No fields to update")
    set_clauses = [f"{col}=${i+2}" for i, col in enumerate(updates.keys())]
    async with _lc.get_pool_manager().transactional() as conn:
        row = await conn.fetchrow(
            "SELECT owner_id, namespace FROM kg_triples " "WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
        )
        if row is None:
            raise HTTPException(status_code=404, detail=f"Triple {triple_id} not found")
        if not is_root(user) and (row["owner_id"] != user.user_id or row["namespace"] != user.namespace):
            # Non-owner: 404 (same response as missing — don't leak existence).
            raise HTTPException(status_code=404, detail=f"Triple {triple_id} not found")
        # CROSS-T33: a PATCH resurrects the row it writes onto, so the scope
        # fence applies here exactly as it does on create — but the scope that
        # matters is the TARGET row's ``(owner_id, namespace)``, not the
        # caller's. Root may legitimately patch another tenant's triple (the
        # ownership gate above admits it), and probing the caller's own scope
        # would let root repopulate a mid-deletion tenant unnoticed. Probing
        # the target scope inside the write transaction closes that hole and
        # joins the probe to the write's unit of work. Non-root callers are
        # already pinned to their own scope by the gate above, so the target
        # scope equals the caller scope for them.
        await assert_scope_not_deleting(
            backend,
            owner_id=row["owner_id"],
            namespace=row["namespace"],
            tx=conn,
            user_role=user.role,
        )
        await conn.execute(
            f"UPDATE kg_triples SET {', '.join(set_clauses)} " "WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
            *list(updates.values()),
        )
        row = await conn.fetchrow(
            "SELECT id, subject, predicate, object, subject_type, object_type, "
            "valid_from, valid_until, memory_id, confidence, created "
            "FROM kg_triples WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
        )
    return _row_to_triple(row)


@router.delete("/triples/{triple_id}", status_code=204)
async def delete_triple(triple_id: str, user: UserContext = Depends(get_current_user)):
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    require_postgres_pool_or_503(route_label="DELETE /v1/kg/triples/{triple_id}")
    async with _lc.get_pool_manager().transactional() as conn:
        row = await conn.fetchrow(
            "SELECT owner_id, namespace FROM kg_triples " "WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
        )
        if row is None:
            raise HTTPException(status_code=404, detail=f"Triple {triple_id} not found")
        if not is_root(user) and (row["owner_id"] != user.user_id or row["namespace"] != user.namespace):
            raise HTTPException(status_code=404, detail=f"Triple {triple_id} not found")
        await conn.execute(
            "DELETE FROM kg_triples WHERE id=$1 AND deleted_at IS NULL",
            triple_id,
        )
