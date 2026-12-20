"""Shared backend / RLS helpers for the route handlers.

Hosts the helpers that multiple route modules need so they can stay
behaviourally identical without growing a route-to-route import cycle.

The helpers are deliberately small: a 503 wrapper around the active
persistence backend, and an RLS-context applier that no-ops on
SQLite and on unauthenticated calls. Anything richer than that
should grow in a domain or persistence module instead.
"""

from __future__ import annotations

from fastapi import HTTPException

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext
from mnemos.core.replica_error import check_replica_write_allowed
from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AUDIT_CAPABILITY,
    CONSULTATIONS_CAPABILITY,
    FEDERATION_CAPABILITY,
    OAUTH_CAPABILITY,
    SESSIONS_CAPABILITY,
    STATE_CAPABILITY,
    AclPersistence,
    AuditPersistence,
    BackendCapabilityMissing,
    ConsultationsPersistence,
    FederationPersistence,
    OAuthPersistence,
    SessionsPersistence,
    StatePersistence,
)


def backend_or_503():
    """Return the active persistence backend or raise 503."""
    backend = _lc._persistence_backend
    if backend is None:
        raise HTTPException(
            status_code=503,
            detail="Persistence backend not available",
        )
    return backend


def require_write_allowed() -> None:
    """Reject a mutation on a read-only Postgres standby.

    Raises 503 with the machine-readable body
    ``{"error": "replica_read_only", "primary_hint": ...}``. Call it at the
    top of every mutating route handler. No-op when replica mode is off
    (primary, or any non-Postgres backend — they never enter replica mode).

    This is the SINGLE canonical definition; route modules import it from
    here (admin.py and oauth.py at module level) rather than redefining it.
    """
    check_replica_write_allowed()


def _capability_503(capability: str, backend: object) -> HTTPException:
    backend_name = type(backend).__name__
    return BackendCapabilityMissing(capability, backend_name)


def require_backend_capability(backend: object, capability: str):
    """Return backend if it advertises ``capability``; otherwise raise 503."""
    capabilities = getattr(backend, "capabilities", None)
    if capabilities is None:
        return backend
    if capability not in set(capabilities):
        raise _capability_503(capability, backend)
    return backend


def require_oauth_backend():
    backend = require_backend_capability(backend_or_503(), OAUTH_CAPABILITY)
    if not isinstance(backend, OAuthPersistence) and not hasattr(backend, "oauth"):
        raise _capability_503(OAUTH_CAPABILITY, backend)
    return backend


def require_sessions_backend():
    backend = require_backend_capability(backend_or_503(), SESSIONS_CAPABILITY)
    if not isinstance(backend, SessionsPersistence) and not hasattr(backend, "sessions"):
        raise _capability_503(SESSIONS_CAPABILITY, backend)
    return backend


def require_consultations_backend():
    backend = require_backend_capability(backend_or_503(), CONSULTATIONS_CAPABILITY)
    if not isinstance(backend, ConsultationsPersistence) and not hasattr(backend, "consultations"):
        raise _capability_503(CONSULTATIONS_CAPABILITY, backend)
    return backend


def require_federation_backend():
    backend = require_backend_capability(backend_or_503(), FEDERATION_CAPABILITY)
    if not isinstance(backend, FederationPersistence) and not hasattr(backend, "federation"):
        raise _capability_503(FEDERATION_CAPABILITY, backend)
    return backend


def require_audit_backend():
    backend = require_backend_capability(backend_or_503(), AUDIT_CAPABILITY)
    if not isinstance(backend, AuditPersistence) and not hasattr(backend, "audit_chain"):
        raise _capability_503(AUDIT_CAPABILITY, backend)
    return backend


def require_state_backend():
    backend = require_backend_capability(backend_or_503(), STATE_CAPABILITY)
    if not isinstance(backend, StatePersistence) and not hasattr(backend, "state_kv"):
        raise _capability_503(STATE_CAPABILITY, backend)
    return backend


def require_acl_backend():
    backend = require_backend_capability(backend_or_503(), ACL_CAPABILITY)
    if not isinstance(backend, AclPersistence) and not hasattr(backend, "acl"):
        raise _capability_503(ACL_CAPABILITY, backend)
    return backend


def capability_exception_to_503(exc: BackendCapabilityMissing) -> HTTPException:
    return exc


async def assert_scope_not_deleting(
    backend: object,
    *,
    owner_id: str,
    namespace: str | None,
    tx: object | None = None,
    user_role: str | None = None,
    skip_root_scope: bool = False,
) -> None:
    """Refuse (409) a non-memory write onto a scope mid-deletion (CROSS-T33).

    The KG / journal / state / entities / sessions write paths insert straight
    through a scope whose deletion request is inside its grace window: the row
    lands with ``deleted_at IS NULL``, the next sweep cannot see it, and the
    hard-delete phase — which only removes rows already carrying
    ``deleted_at IS NOT NULL`` — skips it forever, while the deletion request
    and the audit log record the scope as erased.

    The probe is the same storage capability the memory paths use
    (``backend.deletion_fence``), scoped to the deletion request's own
    ``(principal, namespace)`` unit, so it can never disagree with the sweep
    that erases the rows. Pass ``tx`` — the transaction the write runs in —
    and the probe joins it: fence read and write are one unit of work, so a
    confirmation cannot land between them. Every route call site in this
    branch passes ``tx``; a caller that omits it gets the probe's own
    transaction, which is the shape the pre-transaction import paths use.
    On a caller ``tx`` an unwired facade fails CLOSED (``NotImplementedError``
    -> 503 with ``Retry-After``), never a silently-accepted write.

    The root tombstone-injection bypass is the CALLER's decision, made by
    passing ``skip_root_scope=True`` only when the scope being probed is the
    root caller's own. A root write into ANOTHER tenant's mid-deletion scope is
    a repopulation the fence must still stop, exactly as the bulk memory path
    does; ``user_role`` is checked so the bypass cannot be triggered by a
    non-root principal that merely claims the flag. Object-level routes
    (KG triple PATCH, entity PATCH/link) therefore probe the TARGET row's
    resolved ``(owner, namespace)`` — never the caller's — so root editing
    another tenant's row is fenced by that tenant's deletion state.
    """
    from mnemos.domain.deletion_fence import assert_no_active_deletion

    if skip_root_scope and user_role == "root":
        return
    await assert_no_active_deletion(backend, owner_id=owner_id, namespace=namespace, tx=tx)


def require_postgres_pool_or_503(*, route_label: str = "this endpoint"):
    """Return the raw database pool or raise a 503 with profile-aware
    detail.

    Per the §0b governing rule the pool is resolved through the
    persistence FACADE (``backend.pool``), never the lifecycle
    module global: the facade owns the pool on every backend that has
    one, and backends that genuinely cannot supply a raw pool surface
    one as ``None``. On SQLite/edge profiles that facade surface is
    deliberately absent — those routes are Postgres-only-by-design,
    not transiently down. Distinguishing the two failure modes in the
    503 detail saves operators on edge profiles from chasing a
    phantom outage.

    Returns the pool for caller use. Raises HTTPException(503) with:
      * "endpoint requires Postgres backend ..." when any non-Postgres
        persistence backend is active (the route is fundamentally
        unsupported on that backend).
      * "Database pool not available" when the backend is Postgres
        but the pool isn't (transient — startup race or pool
        terminated mid-request).
    """
    backend = _lc._persistence_backend
    if backend is not None:
        pool = getattr(backend, "pool", None)
        if pool is not None:
            return pool
    # Last-resort legacy fallback (F-06 (c)): the lifecycle IS the
    # pool's owner — it constructs the asyncpg pool and holds the
    # module-global. No facade is registered yet when this path runs
    # (e.g. the transient startup race the "Database pool not
    # available" branch below exists for); reading the owner's
    # own global here is owner access, not a route bypassing the
    # persistence ABC.
    pool = _lc._pool
    if pool is not None:
        return pool

    # Pool is None. Decide whether that's a profile artefact or a
    # transient outage.
    backend = _lc._persistence_backend
    backend_kind = type(backend).__name__ if backend is not None else None
    if backend_kind and backend_kind != "PostgresBackend":
        raise HTTPException(
            status_code=503,
            detail=(
                f"{route_label} requires the Postgres backend; "
                f"this deployment is configured with {backend_kind}. "
                f"Choose a backend that implements this route before "
                f"enabling it."
            ),
        )
    raise HTTPException(
        status_code=503,
        detail="Database pool not available",
    )


async def maybe_set_pg_rls(tx, user: UserContext) -> None:
    """Apply Postgres RLS GUCs inside a backend-neutral transaction.

    No-op on SQLite (no RLS). Postgres ``transactional()`` already
    opened a transaction before yielding, so ``SET LOCAL`` applies
    only within that scope.

    Repository SQL also bakes the visibility predicate inline as
    primary enforcement; this helper is defense-in-depth for the
    Postgres path. Every read endpoint that goes through
    ``backend.transactional()`` should call this before the first
    repository read so RLS-enabled deployments do not fall back to
    the personal_bypass policy when ``mnemos.current_user_id`` is
    unset.
    """
    if not _lc._rls_enabled or not user.authenticated:
        return
    from mnemos.persistence.postgres import PostgresTransaction

    if not isinstance(tx, PostgresTransaction):
        return
    # Postgres ``SET LOCAL`` syntax does NOT accept bind parameters
    # (https://www.postgresql.org/docs/current/sql-set.html — value
    # must be a literal). Use ``set_config(name, value, is_local)``
    # instead, which IS a function and therefore parameterizable;
    # third argument ``true`` makes it transaction-local, equivalent
    # to SET LOCAL. The earlier ``SET LOCAL ... = $1`` form would
    # raise a syntax error on RLS-enabled Postgres deployments,
    # converting every authenticated read into a 500 before the
    # protected query ran.
    await tx.conn.execute(
        "SELECT set_config('mnemos.current_user_id', $1, true)",
        user.user_id,
    )
    await tx.conn.execute(
        "SELECT set_config('mnemos.current_role', $1, true)",
        user.role,
    )


def require_webhooks_backend():
    """Return a backend exposing the webhook repository CRUD surface.

    ``supports_webhooks`` deliberately describes end-to-end event delivery,
    not whether subscription and delivery-history rows can be managed.  The
    route layer needs the narrower repository capability, so resolve the
    accessor directly without changing the delivery-worker capability flag.
    """
    backend = backend_or_503()
    try:
        repository = backend.webhooks
    except (AttributeError, BackendCapabilityMissing):
        raise BackendCapabilityMissing("webhooks", type(backend).__name__)
    if repository is None:
        raise BackendCapabilityMissing("webhooks", type(backend).__name__)
    return backend


__all__ = [
    "assert_scope_not_deleting",
    "backend_or_503",
    "capability_exception_to_503",
    "maybe_set_pg_rls",
    "require_acl_backend",
    "require_audit_backend",
    "require_backend_capability",
    "require_consultations_backend",
    "require_federation_backend",
    "require_oauth_backend",
    "require_postgres_pool_or_503",
    "require_sessions_backend",
    "require_state_backend",
    "require_webhooks_backend",
]
