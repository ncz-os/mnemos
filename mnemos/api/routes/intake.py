"""Source intake management API."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import backend_or_503, maybe_set_pg_rls, require_write_allowed
from mnemos.domain.intake.connectors import CONNECTORS
from mnemos.domain.intake.pipeline import IntakeEngine
from mnemos.persistence.base import (
    BackendCapabilityMissing, SourceIntakeDuplicate, SourceIntakeInvalid,
    SourceIntakeNotFound, require_source_intake,
)
from mnemos.workers.intake import intake_enabled

router = APIRouter(prefix="/v1/intake", tags=["intake"])


class RegisterSource(BaseModel):
    source_id: str = Field(min_length=1, max_length=128)
    connector: str
    config: dict[str, Any]
    namespace: str | None = None
    enabled: bool = True
    schedule_minutes: int | None = Field(default=None, ge=1, le=10080)


def _backend():
    backend = backend_or_503()
    try:
        repo = require_source_intake(backend)
    except BackendCapabilityMissing as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return backend, repo


def _scope(user: UserContext, namespace: str | None = None) -> str:
    if user.role == "root":
        return namespace or user.namespace or "default"
    if namespace and namespace != user.namespace:
        raise HTTPException(status_code=403, detail="cross-namespace source access requires root")
    if not user.namespace:
        raise HTTPException(status_code=403, detail="source access requires a namespace")
    return user.namespace


_ROOT_ONLY_CONNECTORS = frozenset({"local_directory"})


def _require_connector_allowed(user: UserContext, connector: str) -> None:
    """Connectors that read server-side paths are limited to root principals."""
    if connector in _ROOT_ONLY_CONNECTORS and user.role != "root":
        raise HTTPException(status_code=403, detail="this connector requires root")


def _owns(source: Any, user: UserContext) -> None:
    if user.role != "root" and source.owner_id != user.user_id:
        raise HTTPException(status_code=404, detail="source not found")


def _item(row: Any) -> dict[str, Any]:
    return {key: getattr(row, key) for key in (
        "source_id", "connector", "config", "namespace", "owner_id", "created_at", "enabled",
        "schedule_minutes", "last_pull_at", "last_content_hash", "last_status", "failure_count", "last_error",
    )}


def _engine(backend: Any, repo: Any) -> IntakeEngine:
    engine = getattr(backend, "intake_engine", None)
    if engine is not None:
        return engine
    from mnemos.domain.intake.writers import IntakeWriters

    writer = IntakeWriters(backend)
    return IntakeEngine(repo, CONNECTORS, writer, writer)


class _WriterUnavailable(Exception):
    """No intake memory writer is wired on this backend."""


class _MissingWriter:
    async def write_intake_memory(self, *args: Any, **kwargs: Any) -> None:
        raise _WriterUnavailable("intake memory writer is unavailable")

    async def write_intake_audit(self, *args: Any, **kwargs: Any) -> None:
        return None


@router.post("/sources", status_code=201)
async def register_source(body: RegisterSource, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    backend, repo = _backend()
    namespace = _scope(user, body.namespace)
    if body.connector not in CONNECTORS:
        raise HTTPException(status_code=422, detail="unknown connector")
    _require_connector_allowed(user, body.connector)
    try:
        await CONNECTORS[body.connector].validate_config(body.config)
    except Exception as exc:
        raise HTTPException(status_code=422, detail="invalid connector config") from exc
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        try:
            row = await repo.register_source(tx, source_id=body.source_id, connector=body.connector,
                config=body.config, namespace=namespace, owner_id=user.user_id,
                created_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                enabled=body.enabled, schedule_minutes=body.schedule_minutes)
        except SourceIntakeDuplicate as exc:
            raise HTTPException(status_code=409, detail="source already registered") from exc
        except SourceIntakeInvalid as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _item(row)


@router.get("/sources")
async def list_sources(limit: int = Query(50, ge=1, le=200), after: str | None = None,
                       namespace: str | None = None,
                       user: UserContext = Depends(get_current_user)):
    backend, repo = _backend()
    scope = _scope(user, namespace)
    cursor = None
    if after:
        try:
            created, source_id = json.loads(after)
            cursor = (created, source_id)
        except (ValueError, TypeError):
            raise HTTPException(status_code=400, detail="invalid source cursor") from None
    page: list[Any] = []
    more = False
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        # Non-root principals see only their own sources, so keep paging the
        # namespace until the page is full or the namespace is exhausted.
        while not more:
            rows = await repo.list_sources(tx, namespace=scope, after=cursor, limit=limit + 1)
            for row in rows:
                if user.role != "root" and row.owner_id != user.user_id:
                    continue
                if len(page) == limit:
                    more = True
                    break
                page.append(row)
            if len(rows) < limit + 1:
                break
            cursor = (rows[-1].created_at, rows[-1].source_id)
    return {"sources": [_item(row) for row in page], "next": json.dumps(
        [page[-1].created_at, page[-1].source_id], separators=(",", ":")) if more and page else None}


@router.get("/sources/{source_id}")
async def get_source(source_id: str, user: UserContext = Depends(get_current_user)):
    backend, repo = _backend()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        row = await repo.get_source(tx, source_id)
    if row is None:
        raise HTTPException(status_code=404, detail="source not found")
    _scope(user, row.namespace)
    _owns(row, user)
    return _item(row)


async def _mutate_source(source_id: str, user: UserContext, action: str):
    require_write_allowed()
    backend, repo = _backend()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        row = await repo.get_source(tx, source_id)
        if row is None:
            raise HTTPException(status_code=404, detail="source not found")
        _scope(user, row.namespace)
        _owns(row, user)
        try:
            if action == "delete":
                await repo.delete_source(tx, source_id)
                return {"deleted": True, "source_id": source_id}
            row = await repo.set_source_enabled(tx, source_id=source_id, enabled=action == "enable")
        except SourceIntakeNotFound as exc:
            raise HTTPException(status_code=404, detail="source not found") from exc
    return _item(row)


@router.post("/sources/{source_id}/enable")
async def enable_source(source_id: str, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    return await _mutate_source(source_id, user, "enable")


@router.post("/sources/{source_id}/disable")
async def disable_source(source_id: str, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    return await _mutate_source(source_id, user, "disable")


@router.post("/sources/{source_id}/pull", status_code=202)
async def pull_source(source_id: str, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    if not intake_enabled():
        raise HTTPException(status_code=409, detail="source intake is disabled")
    backend, repo = _backend()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        row = await repo.get_source(tx, source_id)
        if row is None:
            raise HTTPException(status_code=404, detail="source not found")
        _scope(user, row.namespace)
        _owns(row, user)
        try:
            outcome = await _engine(backend, repo).pull(tx, source_id, manual=True)
        except _WriterUnavailable as exc:
            raise HTTPException(status_code=503, detail="intake memory writer is not configured") from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail="source intake is disabled") from exc
    return outcome.__dict__


@router.delete("/sources/{source_id}")
async def delete_source(source_id: str, user: UserContext = Depends(get_current_user)):
    require_write_allowed()
    return await _mutate_source(source_id, user, "delete")


@router.get("/status")
async def intake_status(user: UserContext = Depends(get_current_user)):
    del user
    return {"enabled": intake_enabled(), "scheduler": "enabled" if intake_enabled() else "disabled", "in_flight": 0}
