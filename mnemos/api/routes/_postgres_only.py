"""Helpers for endpoints that still depend on PostgreSQL SQL surfaces."""
from __future__ import annotations

from fastapi import HTTPException

import mnemos.core.lifecycle as _lc
from mnemos.persistence.base import BackendCapabilityMissing


def _backend_or_503():
    backend = _lc._persistence_backend
    if backend is None:
        raise HTTPException(status_code=503, detail="Persistence backend not available")
    return backend


def _require_postgres_backend():
    """Return the active Postgres backend or emit the edge-profile 503."""
    from mnemos.persistence.postgres import PostgresBackend

    backend = _backend_or_503()
    if not isinstance(backend, PostgresBackend):
        raise HTTPException(
            status_code=503,
            detail="this endpoint requires a Postgres backend (server profile)",
        )
    return backend


def _require_morpheus_backend():
    """Return the active backend when it serves the MORPHEUS run surface.

    The run lifecycle is served through ``backend.morpheus`` on every
    engine; queues served by the lease contract are admitted on any such
    engine. A backend without the repository (or without the queue
    capability the trigger route needs) keeps the 503 shape the
    Postgres-only helper emits, now with the capability named.
    """
    from mnemos.persistence.morpheus_queue import queue_served_by

    backend = _backend_or_503()
    try:
        repository = backend.morpheus
    except (AttributeError, NotImplementedError):
        repository = None
    if repository is None:
        raise HTTPException(
            status_code=503,
            detail=f"this endpoint requires a MORPHEUS persistence backend; "
            f"this deployment is configured with {type(backend).__name__}",
        )
    if not queue_served_by(backend):
        raise BackendCapabilityMissing("morpheus_queue", type(backend).__name__)
    return backend

