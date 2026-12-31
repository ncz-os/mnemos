"""Knowledge graph triple endpoints scoped by owner and namespace."""

import uuid
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import assert_scope_not_deleting, backend_or_503, require_write_allowed
from mnemos.core.security import is_root
from mnemos.domain.models import KGTriple, KGTripleCreate, KGTripleListResponse, KGTripleUpdate
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

router = APIRouter(prefix="/v1/kg", tags=["knowledge-graph"])


def _iso(value) -> str:
    return value.isoformat() if hasattr(value, "isoformat") else str(value).replace(" ", "T", 1)


def _row_to_triple(row) -> KGTriple:
    return KGTriple(
        id=row["id"],
        subject=row["subject"],
        predicate=row["predicate"],
        object=row["object"],
        subject_type=row.get("subject_type"),
        object_type=row.get("object_type"),
        valid_from=_iso(row["valid_from"]) if row["valid_from"] else "",
        valid_until=_iso(row["valid_until"]) if row.get("valid_until") else None,
        memory_id=row.get("memory_id"),
        confidence=row["confidence"],
        created=_iso(row["created"]) if row["created"] else "",
    )


def _parse_time(value: str, field: str) -> datetime:
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"{field} must be ISO8601") from exc


@router.post("/triples", response_model=KGTriple, status_code=201)
async def create_triple(req: KGTripleCreate, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    backend = backend_or_503()
    if not is_root(user) and user.namespace is None:
        raise HTTPException(status_code=403, detail="Namespace required")
    fields = req.model_dump(exclude={"object"})
    fields["obj"] = req.object
    for key in ("valid_from", "valid_until"):
        if fields[key]:
            fields[key] = _parse_time(fields[key], key)
        else:
            fields[key] = None

    async with backend.transactional() as tx:
        await assert_scope_not_deleting(
            backend, owner_id=user.user_id, namespace=user.namespace, tx=tx,
            skip_root_scope=True, user_role=user.role,
        )
        if req.memory_id:
            visibility = (
                VisibilityFilter.for_system(include_vault=True) if is_root(user)
                else VisibilityFilter(VisibilityScope.OWN_ONLY, user.user_id, (), user.namespace)
            )
            attached = await backend.memories.get_memory(
                tx, req.memory_id, visibility=visibility, include_archived=True, for_update=True,
            )
            if attached is None or attached["id"] != req.memory_id:
                raise HTTPException(status_code=404, detail=f"memory_id {req.memory_id} not found")

        triple_id = f"kg_{uuid.uuid4().hex[:12]}"
        row = await backend.kg_triples.create_scoped_triple(tx, triple_id, user, fields=fields)
        if row is None:
            raise HTTPException(status_code=409, detail="Triple could not be created")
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
    backend = backend_or_503()
    filters = dict(subject=subject, predicate=predicate, object=object, subject_type=subject_type, object_type=object_type)
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        rows, total = await backend.kg_triples.list_scoped_triples(tx, user, filters=filters, limit=limit, offset=offset)
    return KGTripleListResponse(count=total, triples=[_row_to_triple(row) for row in rows])


@router.get("/timeline/{subject}", response_model=KGTripleListResponse)
async def get_timeline(
    subject: str, limit: int = Query(100, ge=1, le=1000), user: UserContext = Depends(get_current_user)
):
    backend = backend_or_503()
    async with backend.transactional(readonly=True) as tx:
        rows, total = await backend.kg_triples.list_scoped_triples(
            tx, user, filters={"subject": subject}, limit=limit, timeline=True,
        )
    return KGTripleListResponse(count=total, triples=[_row_to_triple(row) for row in rows])


@router.patch("/triples/{triple_id}", response_model=KGTriple)
async def update_triple(triple_id: str, req: KGTripleUpdate, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    backend = backend_or_503()
    fields = req.model_dump(exclude_none=True)
    if "valid_until" in fields:
        fields["valid_until"] = _parse_time(fields["valid_until"], "valid_until")
    if not fields:
        raise HTTPException(status_code=422, detail="No fields to update")
    not_found = f"Triple {triple_id} not found"

    async with backend.transactional() as tx:
        repo = backend.kg_triples
        row = await repo.get_scoped_triple(tx, triple_id, user)
        if row is None:
            raise HTTPException(status_code=404, detail=not_found)
        scope = row["owner_id"], row["namespace"]
        # Take the deletion scope lock before the triple lock, in sweep order.
        await assert_scope_not_deleting(backend, owner_id=scope[0], namespace=scope[1], tx=tx, user_role=user.role)
        row = await repo.get_scoped_triple(tx, triple_id, user, for_update=True)
        if row is None or (row["owner_id"], row["namespace"]) != scope:
            raise HTTPException(status_code=404, detail=not_found)
        row = await repo.update_scoped_triple(tx, triple_id, user, fields=fields)
        if row is None:
            raise HTTPException(status_code=404, detail=not_found)
    return _row_to_triple(row)


@router.delete("/triples/{triple_id}", status_code=204)
async def delete_triple(triple_id: str, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    backend = backend_or_503()
    async with backend.transactional() as tx:
        if not await backend.kg_triples.delete_scoped_triple(tx, triple_id, user):
            raise HTTPException(status_code=404, detail=f"Triple {triple_id} not found")
