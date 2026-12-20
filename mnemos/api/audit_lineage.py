"""Audit lineage lookup shared by REST and MCP."""

from fastapi import HTTPException

from mnemos.api.persistence_helpers import (
    AUDIT_CAPABILITY,
    _capability_503,
    backend_or_503,
    maybe_set_pg_rls,
)
from mnemos.audit import derive_writer_keypair, load_root_keypair
from mnemos.audit.route_helper import memory_id_to_audit_bytes
from mnemos.core.auth_context import UserContext
from mnemos.core.security import is_root
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.workers.audit_sealer import audit_chain_enabled


def audit_chain_repo_or_503(backend):
    """Return ``backend.audit_chain`` when wired, else raise the canonical 503."""
    chain = getattr(backend, "audit_chain", None)
    if chain is None:
        raise HTTPException(
            status_code=503,
            detail="backend has no audit_chain repository",
        )
    return chain


def checked_audit_backend(backend):
    """Verify a resolved backend serves the audit-chain capability and repository.

    Raises 503 when the backend does not advertise ``AUDIT_CAPABILITY``,
    lacks the ``audit_chain`` repository attribute, or has
    ``backend.audit_chain is None`` (capability advertised but repository
    unavailable). Callers keep a single 503 path per condition.
    """
    capabilities = getattr(backend, "capabilities", None)
    if capabilities is not None and AUDIT_CAPABILITY not in set(capabilities):
        raise _capability_503(AUDIT_CAPABILITY, backend)
    if not hasattr(backend, "audit_chain"):
        raise _capability_503(AUDIT_CAPABILITY, backend)
    audit_chain_repo_or_503(backend)
    return backend


async def read_audit_lineage(memory_id_str: str, entries: bool, user: UserContext) -> dict:
    if not audit_chain_enabled():
        raise HTTPException(
            status_code=503,
            detail="audit chain disabled (MNEMOS_AUDIT_CHAIN not 'on')",
        )
    backend = checked_audit_backend(backend_or_503())
    try:
        memory_id_to_audit_bytes(memory_id_str)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    from mnemos.audit.lineage import verify_memory_lineage
    from mnemos.persistence.visibility import VisibilityScope

    try:
        _, trusted_root = load_root_keypair()
    except ValueError:
        trusted_root = None

    # Writer keys derive from the session secret the same way the writer
    # derived them; without a secret there is nothing to compare against.
    # The secret stays in this scope: only a closure that maps one writer
    # id to its expected public key crosses into the report, so a chain
    # naming an unexpected writer cannot turn the endpoint into a key
    # derivation oracle for arbitrary ids.
    from mnemos.core.config import get_settings

    _secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8") or None

    def _expected_writer_key(writer_id: str) -> bytes | None:
        if not _secret:
            return None
        try:
            return derive_writer_keypair(_secret, writer_id)[1]
        except (ValueError, TypeError):
            # A key that cannot be derived for this writer id fails the
            # trust comparison for that writer — checked and untrusted —
            # instead of raising out of the read-only report as a 500.
            return None

    trusted_writer_key_fn = _expected_writer_key if _secret else None

    visibility = VisibilityFilter.for_read(
        user,
        namespace=None if is_root(user) else user.namespace,
        include_secrets=is_root(user),
    )
    # Version NUMBERS are read without the per-snapshot tenancy filter: a
    # snapshot the caller may not read is still a version that exists, and
    # hiding it would report a gap that is not there. Only numbers leave
    # this route; the caller has already been shown to read the memory.
    version_numbers_visibility = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        memory_row = await backend.memories.get_memory(
            tx,
            memory_id_str,
            visibility=visibility,
            include_archived=True,
        )
        if memory_row is None:
            raise HTTPException(
                status_code=404,
                detail=f"no audit entries for memory_id={memory_id_str}",
            )
        return await verify_memory_lineage(
            backend,
            tx,
            memory_id=memory_id_str,
            visibility=version_numbers_visibility,
            trusted_root_pubkey=trusted_root,
            trusted_writer_key_fn=trusted_writer_key_fn,
            include_entries=entries,
        )
