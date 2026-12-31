"""Operator maintenance of the model recorded with each stored vector.

Vectors written before the record existed name no model. The server cannot
know which one produced them and does not guess; the operator states it with
:func:`attribute_vectors`. Vectors recorded in another space than the store's
are handed back to the backfill with :func:`release_vectors`.

:func:`reembed_store` does the whole move to another model of the same width.

All work in short transactions, one page of ids at a time, and only report
what they would do unless ``apply`` is set. All can be repeated: a page that
was committed is not touched again.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Sequence

from mnemos.core.embedding_identity import (
    can_have_width,
    checked_vector,
    identity_record,
    known_width,
    space_satisfies,
    vector_identity,
    vector_space,
)
from mnemos.persistence.stored_width import (
    StoredVectors,
    read_stored_vectors,
    read_transaction,
    require_inline_vectors_repaired,
)

DEFAULT_PAGE = 200


def _space_of(model: str) -> str:
    space = vector_space(model)
    if space is None:
        raise ValueError("a model name is required")
    return space


async def _audit_released(tx: Any, memory_ids: list[str]) -> None:
    """Sign each row as it is without its vector, in the transaction that cleared it.

    The previous entry may have signed the vector that is gone. The entry
    written here holds before and after the backfill stores a new one.
    """
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit
    from mnemos.core.config import audit_chain_enabled_flag

    if not audit_chain_enabled_flag():
        return
    for memory_id in memory_ids:
        snapshot = await fetch_audit_snapshot(tx, memory_id)
        await write_transaction_audit(
            tx, op="update", memory_id_str=memory_id, snapshot=snapshot, writer_id="system:embedding-maintenance"
        )


async def require_model_records(backend: Any) -> None:
    """Refuse to work on a schema without the model records, instead of creating them."""
    from mnemos.persistence.stored_width import _is_absent
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    try:
        async with read_transaction(backend) as tx:
            await _Ops(tx, transaction_dialect(tx)).fetchall(
                "SELECT memory_id, vector_space, vector_dimension, attribution FROM memory_embedding_models WHERE 1 = 0"
            )
            await _Ops(tx, transaction_dialect(tx)).fetchall(
                "SELECT claim_id, vector_space FROM embedding_store_claim WHERE 1 = 0"
            )
    except Exception as exc:
        if not _is_absent(exc):
            raise RuntimeError(f"the embedding model records could not be read: {exc}") from exc
        raise RuntimeError(
            "this database has no current embedding model records; run `mnemos db ensure-schema` first"
        ) from exc
    await require_inline_vectors_repaired(backend)


async def attribute_vectors(
    backend: Any, model: str, *, apply: bool = False, page: int = DEFAULT_PAGE
) -> dict[str, Any]:
    """Record ``model`` as the producer of every live vector that has no record.

    An existing record is never changed. A vector of a width the named model
    does not produce is refused and counted.
    """
    model = model.strip()
    space = _space_of(model)
    result: dict[str, Any] = {
        "model": model,
        "vector_space": space,
        "known_dimension": known_width(model),
        "applied": apply,
        "without_model": 0,
        "declared": 0,
        "refused": 0,
    }
    after: str | None = None
    while True:
        async with backend.transactional() if apply else read_transaction(backend) as tx:
            ids = await backend.memories.list_vectors_without_model(tx, after_id=after, limit=page)
            if ids and apply:
                outcome = await backend.memories.declare_embedding_models(tx, ids, model)
                result["declared"] += outcome["declared"]
                result["refused"] += outcome["refused"]
        if not ids:
            return result
        result["without_model"] += len(ids)
        after = ids[-1]


async def _checked_store(
    backend: Any, model: str, *, recorded_is_enough: bool = False, exact_target: bool = False
) -> StoredVectors:
    """The store's vectors, refused when they are unusable or ``model`` cannot be of their width.

    With ``recorded_is_enough`` a model the store has vectors of is accepted as it is.
    """
    stored = await read_stored_vectors(backend)
    if recorded_is_enough and (_space_of(model) if exact_target else stored.space_named(model)) in stored.spaces:
        return stored
    if stored.width is not None and not can_have_width(model, stored.width):
        stored.refuse_width(known_width(model), model)
    return stored


async def _complete_records(backend: Any) -> None:
    """Fill in what records of an earlier version leave out; a comparison needs all of them."""
    while True:
        async with backend.transactional() as tx:
            if not await backend.memories.complete_embedding_records(tx):
                return


async def _plan_release(backend: Any, space: str, *, page: int, replace_unverified: bool) -> dict[str, list[str]]:
    """What a release to ``space`` concerns, over the whole store; reads only."""
    total: dict[str, list[str]] = {"release": [], "without_text": [], "stale": []}
    after: str | None = None
    while True:
        async with read_transaction(backend) as tx:
            ids = await backend.memories.list_recorded_vectors(tx, after_id=after, limit=page)
            if ids:
                plan = await backend.memories.plan_vector_release(tx, ids, space, replace_unverified=replace_unverified)
                for key in total:
                    total[key] += plan[key]
        if not ids:
            return total
        after = ids[-1]


def _resolve_target(stored: StoredVectors, named: str, produced: str, *, exact_target: bool = False) -> str:
    """The space of an applied run: the one the count was made for.

    When the name stands for a version the store already records and the
    configured embedder produces another, the count and the run would keep
    different vectors.
    """
    if exact_target:
        if produced != _space_of(named):
            raise RuntimeError(
                f"the exact target is {named}, but the configured embedder produces {produced}; nothing was changed"
            )
        return produced
    counted = stored.space_named(named)
    if counted in stored.spaces and produced != counted:
        raise RuntimeError(
            f"{named} stands for {counted} in this store, but the configured embedder produces {produced}; "
            f"nothing was changed. Use --exact-target with {produced} and count again"
        )
    return produced


async def _unattributed_vectors(backend: Any, kept_space: str | None = None) -> tuple[int, bool]:
    """Count unidentified vectors and check whether the store already holds the target claim.

    The count includes the vectors of deleted memories.
    """
    async with read_transaction(backend) as tx:
        summary = await backend.memories.embedding_space_summary(tx)
        claim = await backend.memories.claimed_embedding_space(tx)
    return _attribution_counts(summary, kept_space, claim)


def _attribution_counts(summary: dict[str, Any], kept_space: str | None, claim: str | None) -> tuple[int, bool]:
    unknown = int(summary["without_model"]) + int(summary.get("without_model_deleted", 0))
    recorded = any(
        item.get("vector_space") == kept_space and item.get("attribution") == "recorded"
        for item in summary.get("spaces", ())
    )
    return unknown, recorded and claim == kept_space


def _require_attributed(unknown: int) -> None:
    """A store moves to another space only once every vector has a recorded model."""
    if unknown:
        raise RuntimeError(
            f"{unknown} vectors have no recorded model; nothing was changed. State the model that produced them "
            "first: `mnemos db attribute-embeddings --model NAME --apply`"
        )


async def release_vectors(
    backend: Any,
    keep_model: str,
    *,
    apply: bool = False,
    page: int = DEFAULT_PAGE,
    space: str | None = None,
    embed_batch: Callable[[list[str]], Awaitable[Sequence[Any]]] | None = None,
    replace_unverified: bool = False,
    discard_unreproducible: bool = False,
    exact_target: bool = False,
) -> dict[str, Any]:
    """Clear vectors recorded in another space than ``keep_model``'s, for the backfill.

    ``space`` is the exact space to keep when the caller established it.
    ``exact_target`` treats the named model as an exact space and verifies it on apply.
    Vectors with no record are counted (``without_model``) and left alone.
    A new claim requires attribution first. Archived vectors stay in place
    because the backfill does not embed archived memories.
    A vector its record no longer describes is kept, with the record, unless
    ``replace_unverified`` says it is to be embedded again. A vector of a
    memory without text cannot be computed again (``without_text``): nothing
    is cleared while there is one, unless ``discard_unreproducible`` allows
    removing them. ``embed_batch`` is the embedder that will fill the released
    rows: before anything is cleared, one of its vectors must be storable and
    of ``keep_model``.
    """
    explicit_space = space is not None
    if space is None:
        named = _space_of(keep_model)
        stored = await _checked_store(backend, keep_model, recorded_is_enough=True, exact_target=exact_target)
        space = named if exact_target else stored.space_named(keep_model)
        if apply and (embed_batch is not None or exact_target):
            from mnemos.domain.embedding_backfill import _default_embed_batch

            produced = await _probe(backend, embed_batch or _default_embed_batch, named, stored)
            space = _resolve_target(stored, keep_model, produced, exact_target=exact_target)
    plan = await _plan_release(backend, space, page=page, replace_unverified=replace_unverified)
    unknown, already_claimed = await _unattributed_vectors(backend, space)
    result: dict[str, Any] = {
        "vector_space": space,
        "applied": apply,
        "outside_space": sum(len(ids) for ids in plan.values()),
        "without_text": len(plan["without_text"]),
        "kept_unverified": len(plan["stale"]),
        "without_model": unknown,
        "requires_attribution": bool(unknown and not already_claimed),
        "released": 0,
    }
    if not apply:
        return result
    if not already_claimed:
        _require_attributed(unknown)
    if plan["without_text"] and not discard_unreproducible:
        raise RuntimeError(
            f"{len(plan['without_text'])} vectors belong to memories without text and could not be computed "
            f"again (for example {', '.join(plan['without_text'][:10])}); nothing was changed. Give those "
            "memories text or delete them, or remove their vectors for good with --discard-unreproducible"
        )
    # A standalone count with nothing to clear leaves the store as it was.
    # An explicit space also serves reembed, which can have only pending rows.
    if not explicit_space and not plan["release"] and not plan["without_text"]:
        return result
    await _complete_records(backend)
    # The store belongs to the kept space from here on: writers of another
    # model are refused while its vectors are cleared and embedded again.
    async with backend.transactional() as tx:
        previous = await backend.memories.claim_embedding_space(tx, space)
        # The exclusive lock covers this second read and the commit. A change
        # since the preview rolls back the claim, even for an empty release.
        summary = await backend.memories.embedding_space_summary(tx)
        unknown, already_claimed = _attribution_counts(summary, space, previous)
        if not already_claimed:
            _require_attributed(unknown)
    after: str | None = None
    while True:
        async with backend.transactional() as tx:
            ids = await backend.memories.list_recorded_vectors(tx, after_id=after, limit=page)
            if ids:
                released = await backend.memories.release_vectors_outside_space(
                    tx,
                    ids,
                    space,
                    replace_unverified=replace_unverified,
                    discard_unreproducible=discard_unreproducible,
                )
                await _audit_released(tx, released)
                result["released"] += len(released)
        if not ids:
            return result
        after = ids[-1]


async def reembed_store(
    backend: Any,
    model: str,
    *,
    apply: bool = False,
    batch_size: int = 32,
    embed_batch: Callable[[list[str]], Awaitable[Sequence[Any]]] | None = None,
    discard_unreproducible: bool = False,
    exact_target: bool = False,
) -> dict[str, Any]:
    """Embed every live memory with ``model``, clearing the vectors of other models.

    Everything that would stop it is checked before the first vector is
    cleared, including one real embedding. Memories that already have a
    verified vector of ``model`` are skipped, so running it again continues an
    earlier run. After an applied run, ``unverified`` counts the live memories
    whose vector is still not known to be of ``model``.
    """
    from mnemos.domain.embedding_backfill import _default_embed_batch, backfill_embeddings

    named = _space_of(model)
    stored = await _checked_store(backend, model)
    _require_attributed((await _unattributed_vectors(backend))[0])
    embed_batch = embed_batch or _default_embed_batch
    space = named if exact_target else stored.space_named(model)
    if apply:
        produced = await _probe(backend, embed_batch, named, stored)
        space = _resolve_target(stored, model, produced, exact_target=exact_target)
    released = await release_vectors(
        backend,
        model,
        apply=apply,
        space=space,
        replace_unverified=True,
        discard_unreproducible=discard_unreproducible,
    )
    backfill = await backfill_embeddings(
        backend, apply=apply, batch_size=batch_size, embed_batch=embed_batch, space=space if apply else None
    )
    unverified = 0
    if apply:
        # Another space, or a record that no longer describes the stored vector.
        left = await _plan_release(backend, space, page=DEFAULT_PAGE, replace_unverified=True)
        unverified = len(left["release"]) + len(left["without_text"])
        after: str | None = None
        while True:
            async with read_transaction(backend) as tx:
                ids = await backend.memories.list_vectors_without_model(tx, after_id=after, in_use=True)
            if not ids:
                break
            unverified += len(ids)
            after = ids[-1]
    return {"model": model, "applied": apply, "release": released, "backfill": backfill, "unverified": unverified}


async def _probe(
    backend: Any,
    embed_batch: Callable[[list[str]], Awaitable[Sequence[Any]]],
    named: str,
    stored: StoredVectors,
) -> str:
    """The space of one real embedding, refused unless it is of the named model and fits the store."""
    vector = next(iter(await embed_batch(["embedding check"])), None)
    if not vector:
        raise RuntimeError("the configured embedder returned no vector; nothing was changed")
    try:
        numbers = checked_vector(vector)
    except ValueError as exc:
        raise RuntimeError(f"the configured embedder is not usable: {exc}; nothing was changed") from exc
    identity = vector_identity(vector)
    produced = vector_space(identity.model, identity.model_version) if identity is not None else None
    if produced is None or not space_satisfies(produced, named):
        raise RuntimeError(
            f"the configured embedder uses {produced or 'an unknown model'}, not {named}; nothing was changed. "
            "Configure the new model first (MNEMOS_EMBED_MODEL)"
        )
    if identity_record(numbers) is None:
        raise RuntimeError(
            f"the model record of the vectors of {produced} cannot be stored (the model's name or a value is too "
            "long); nothing was changed"
        )
    stored.refuse_width(len(numbers), "the configured embedder")
    unstorable = getattr(backend.memories, "unstorable_vector", None)
    problem = unstorable(numbers) if unstorable is not None else None
    if problem is not None:
        raise RuntimeError(
            f"this database cannot store the configured embedder's vectors: {problem}; nothing was changed"
        )
    return produced
