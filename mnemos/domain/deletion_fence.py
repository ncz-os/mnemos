"""The CF-09 GDPR active-deletion write fence.

Refuse to write a row onto a scope that is currently being deleted.

Without this fence, a memory added during the 30-day grace window (after the
soft-delete sweep has marked the scope, before the hard-delete phase runs)
would survive past ``hard_deleted``: the hard-delete only removes rows already
carrying ``deleted_at IS NOT NULL``, so a row inserted during grace still has
``deleted_at IS NULL`` and is skipped forever, even though the audit log
claims the user was hard-deleted.

Why this lives in ``mnemos.domain`` and not in ``mnemos.api``
--------------------------------------------------------------
The fence is not route policy — it is a storage-integrity rule that every
write path shares, including ones below the API layer (the MPF/CHARON
importers in ``mnemos.domain.portability`` and ``mnemos.portability``). Those
modules may not import ``mnemos.api`` under the layered import-linter
contract in ``pyproject.toml``, and putting the rule there would force the
importers to either duplicate it (the drift CF-09 is about) or break the
layering. ``mnemos.domain`` sits below both, so it is the one home that every
caller can reach without an upward import. ``mnemos.api.memory_mutations``
re-exports this object under its historical private name, so route imports and
the tests that patch it are unchanged.

Root is the exception: operators may need to inject tombstone rows even
mid-deletion. The bypass is the CALLER's decision — this helper fences
whatever scope it is handed.
"""

from __future__ import annotations

from collections.abc import Iterable
import logging

from fastapi import HTTPException

#: The canonical exception lives in the persistence layer (the layer that owns
#: the deletion-fence storage capability) so the storage adapter never imports
#: ``mnemos.domain``. Re-exported here — same class object — so every existing
#: caller and test keeps the ``mnemos.domain.deletion_fence`` import path.
from mnemos.persistence.base import DeletionFenceUnavailable as DeletionFenceUnavailable


def _active_deletion_detail(active: dict) -> str:
    detail = (
        "This scope is currently subject to an active deletion request; "
        "new writes are rejected until the grace window expires. "
    )
    restore_by = active.get("restore_by")
    if restore_by is not None:
        detail += f"Restore deadline: {restore_by}."
    return detail


def _row_mapping(row: object) -> dict | None:
    """Normalise a repository row into the mapping shape the detail builder reads.

    ``None`` when there is no row. An empty mapping is a REAL answer — the
    repository found a request and returned a row whose fields it could not
    expose — so it is kept: treating "no fields" as "no request" would turn a
    found deletion into an accepted write.
    """
    if row is None:
        return None
    getter = getattr(row, "get", None)
    if callable(getter):
        out: dict = {}
        for key in ("status", "restore_by"):
            value = getter(key)
            if value is not None:
                out[key] = value
        return out
    try:
        return {"status": row["status"], "restore_by": row["restore_by"]}  # type: ignore[index]
    except Exception:
        return {}


def _fence_repository(backend) -> object | None:
    """Resolve ``backend.deletion_fence`` without tripping over its contract.

    ``CorePersistence.deletion_fence`` is a property that RAISES
    ``NotImplementedError`` on a facade that has not wired the repository
    (the base-class default, so an unwired backend fails loudly instead of
    silently accepting a write inside a GDPR deletion). A bare
    ``getattr(backend, "deletion_fence", None)`` does NOT absorb that:
    ``getattr`` only swallows ``AttributeError``, so the property's
    ``NotImplementedError`` escapes the lookup itself and the probe dies
    before the worker fallback can run. Both spellings of "not wired" —
    attribute absent and attribute raising — resolve to ``None`` here, and
    so does a facade that advertises the property but yields ``None``.
    """
    try:
        repository = backend.deletion_fence
    except NotImplementedError:
        return None
    except AttributeError:
        return None
    return repository or None


async def _probe_repository(backend, tx, *, owner_id: str, namespace: str | None):
    """Probe through the persistence facade on ``tx``.

    Returns ``(answer, wired)`` where ``wired`` is False when the backend has
    not shipped the repository (the facade property raises
    ``NotImplementedError`` or is absent). Only that case may fall back; a real
    failure while probing is reported to the caller so it fails closed rather
    than being retried on a second path.
    """
    repository = _fence_repository(backend)
    if repository is None:
        return None, False
    try:
        row = await repository.active_for_scope(
            tx,
            target_user_id=owner_id,
            target_namespace=namespace,
        )
    except NotImplementedError:
        return None, False
    return _row_mapping(row), True


async def _probe_scope(
    backend,
    *,
    owner_id: str,
    namespace: str | None,
    tx: object | None = None,
) -> dict | None:
    """Ask whether ``owner_id``/``namespace`` is inside an active deletion.

    Two paths, one question. With a ``tx`` the probe runs on the caller's own
    transaction through the ABC (``backend.deletion_fence.active_for_scope``) —
    the fence and the write it guards are one unit of work, ordered against
    sweep activation. Without one, the probe reads through
    a transaction of its own: the ABC on a backend that wires it, otherwise the
    worker's own probe. The fallback exists so the fence never disappears just
    because a facade is missing; it is not a retry of a failed probe.

    Fail-closed: when the caller hands us their own transaction the probe
    MUST come from the repository wired on it. Falling back to a second
    transaction there would split the unit of work (and break backends that
    serialise transactions), and returning "no request" because the facade
    is not wired yet would turn an unwired backend into silently accepted
    writes. So an unwired facade on a caller ``tx`` raises, and the caller
    surfaces 503 with ``Retry-After`` rather than accepting the write.
    """
    if tx is not None:
        answer, wired = await _probe_repository(backend, tx, owner_id=owner_id, namespace=namespace)
        if not wired:
            raise NotImplementedError("deletion fence repository is not wired on this backend")
        return answer
    repository = _fence_repository(backend)
    if repository is not None:
        async with backend.transactional() as own_tx:
            answer, wired = await _probe_repository(backend, own_tx, owner_id=owner_id, namespace=namespace)
        if wired:
            return answer
    from mnemos.persistence.worker_lifecycle import active_deletion_for_scope

    row = await active_deletion_for_scope(backend, target_user_id=owner_id, target_namespace=namespace)
    return _row_mapping(row)


async def assert_no_active_deletion(
    backend,
    *,
    owner_id: str,
    namespace: str | None,
    tx: object | None = None,
) -> None:
    """Refuse (409) a write onto a (owner_id, namespace) scope mid-deletion.

    ``tx`` is optional: pass the transaction the write is about to run in and
    the probe joins it (no second handle, so it is safe on a backend that
    serializes transactions). Omit it and the probe reads through its own
    transaction, which is useful for preflight validation.
    """
    try:
        active = await _probe_scope(backend, owner_id=owner_id, namespace=namespace, tx=tx)
    except Exception as exc:
        logging.getLogger(__name__).warning("Deletion scope validation unavailable")
        raise DeletionFenceUnavailable() from exc
    if active is not None:
        raise HTTPException(status_code=409, detail=_active_deletion_detail(active))


async def assert_no_active_deletion_for_scopes(
    backend,
    scopes: Iterable[tuple[str, str | None]],
    *,
    skip: Iterable[tuple[str, str | None]] = (),
    tx: object | None = None,
) -> None:
    """Probe every DISTINCT target scope of a multi-row write, once each.

    Bulk/import paths write many rows in one request, potentially across
    several (owner_id, namespace) pairs (``preserve_owner`` restores). Probing
    per item makes a 1000-row batch 1000 round trips, so the pairs are
    de-duplicated first: one probe per scope, and the whole request is refused
    with the same 409 the single create returns.

    ``skip`` names scopes the caller is allowed to write to anyway — the root
    tombstone-injection bypass. Sorted before probing so the refusal is
    deterministic when several scopes are mid-deletion. Pass the write
    transaction to keep the scope checks and the batch write together.
    """
    blocked = set(skip)
    for owner_id, namespace in sorted(set(scopes) - blocked, key=lambda s: (s[0], s[1] or "")):
        await assert_no_active_deletion(backend, owner_id=owner_id, namespace=namespace, tx=tx)


_DELETION_PAGE = 1000


async def lock_memory_identities(backend, memory_ids: Iterable[str], *, tx: object) -> None:
    """Serialize ``tx`` against deletions and other imports of ``memory_ids``.

    An import takes this for every id it reads or writes under (the id in the
    file, the id the row is stored under, and each memory its dependent rows
    attach to) before its first deletion-log read, and keeps it to commit.
    """
    wanted = sorted({str(item) for item in memory_ids if item is not None})
    if not wanted:
        return
    lock = getattr(getattr(backend, "memories", None), "lock_memory_identities", None)
    if lock is not None:
        await lock(tx, wanted)


async def deleted_memory_ids(
    backend,
    memory_ids: Iterable[str],
    *,
    tx: object | None = None,
    current: bool = False,
) -> set[str]:
    """Which of ``memory_ids`` the deletion log records as removed.

    Imports use this so a completed deletion stays in effect. Errors from the
    repository propagate, so an unreadable log stops the import.

    ``current=True`` (with ``tx``) reads committed state as of now instead of
    the transaction's earlier view, for the recheck an import makes after its
    inserts.
    """
    wanted = set(memory_ids)
    if not wanted:
        return set()
    lookup = getattr(getattr(backend, "memories", None), "fetch_deleted_memory_ids", None)
    if lookup is not None:
        if tx is not None:
            if current:
                return set(await lookup(tx, sorted(wanted), current=True))
            return set(await lookup(tx, sorted(wanted)))
        async with backend.transactional() as own_tx:
            return set(await lookup(own_tx, sorted(wanted)))
    fetch = getattr(getattr(backend, "memories", None), "fetch_deletion_log_for_export", None)
    if fetch is None:
        return set()
    found: set[str] = set()
    cursor: tuple[object, str] | None = None
    while True:
        query = {
            "effective_owner": None,
            "effective_ns": None,
            "hard_limit": _DELETION_PAGE,
            "cursor_executed_at": cursor[0] if cursor else None,
            "cursor_id": cursor[1] if cursor else None,
            "include_secrets": True,
        }
        if tx is not None:
            rows = await fetch(tx, **query)
        else:
            async with backend.transactional() as own_tx:
                rows = await fetch(own_tx, **query)
        page = list(rows)[:_DELETION_PAGE]
        found.update(wanted.intersection(str(row["memory_id"]) for row in page))
        if len(rows) <= _DELETION_PAGE:
            return found
        cursor = (page[-1]["executed_at"], str(page[-1]["id"]))
