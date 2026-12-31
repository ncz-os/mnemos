"""Embed the memories that have no vector, on every persistence backend.

A memory has no vector when the embedder was down as it was written, when a
vector of another model was refused, or after the operator released it. The
rows are read page by page and embedded outside any transaction. Each vector
is stored only while its row still has none and still holds the content that
was embedded, together with the record of the model that produced it.

Content is redacted as on the write path before it reaches the embedder.
Deleted and archived memories are not embedded.
"""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Sequence

from mnemos.core.embedding_identity import VectorRefused, content_revision, vector_identity, vector_space
from mnemos.domain.federation.local_embed import PendingEmbeddingCursor, _expected_dim
from mnemos.persistence.embedding_models import embeddable_text
from mnemos.persistence.stored_width import claimed_space, read_stored_vectors, read_transaction, unusable_vector

logger = logging.getLogger(__name__)

EmbedBatchFn = Callable[[list[str]], Awaitable[Sequence[Any]]]

#: Pages without a single vector before the embedder counts as unavailable.
_MAX_EMPTY_PAGES = 2


async def _default_embed_batch(texts: list[str]) -> Sequence[Any]:
    from mnemos.runtime.embedder import get_embedder

    return await get_embedder().embed_batch(texts)


async def _store(backend: Any, row: Any, vector: Any) -> bool:
    async with backend.transactional() as tx:
        return await backend.memories.fill_pending_embedding(
            tx, str(row["id"]), vector, revision=row["content_hash"] or content_revision(row["content"])
        )


async def backfill_embeddings(
    backend: Any,
    *,
    apply: bool = False,
    batch_size: int = 32,
    limit: int | None = None,
    embed_batch: EmbedBatchFn | None = None,
    space: str | None = None,
    cursor: PendingEmbeddingCursor | None = None,
    validated_width: int | None = None,
) -> dict[str, Any]:
    """Embed pending memories; without ``apply``, only count them.

    A vector of another width or model than the store's vectors ends the run
    before it is stored; ``space`` names the only space to accept. A run on a
    store without recorded vectors keeps to the model it started with.

    ``superseded`` counts rows that changed while they were embedded,
    ``blank`` rows with nothing to embed, ``failed`` rows that got no usable
    vector. ``stopped`` is set when the embedder returned nothing for
    several pages and the rest was not tried.

    Periodic recovery passes the width validated at startup. These passes
    read the current claim, page nonblank rows, and omit the pending count.
    """
    recovery = apply and validated_width is not None
    pending = None
    if not recovery:
        async with read_transaction(backend) as tx:
            pending = await backend.memories.count_pending_embeddings(tx)
    result: dict[str, Any] = {
        "applied": apply,
        "pending": pending,
        "embedded": 0,
        "failed": 0,
        "superseded": 0,
        "blank": 0,
        "stopped": False,
    }
    if not apply:
        return result
    embed_batch = embed_batch or _default_embed_batch
    if recovery:
        dim = validated_width
        claim = await claimed_space(backend)
        spaces = (claim,) if claim else ()
    else:
        stored_vectors = await read_stored_vectors(backend)
        dim = stored_vectors.width or _expected_dim(backend)
        spaces = stored_vectors.store_spaces
    if space:
        spaces = (space,)
    seen = empty_pages = 0
    cursor = cursor if cursor is not None else PendingEmbeddingCursor()
    while limit is None or seen < limit:
        size = batch_size if limit is None else min(batch_size, limit - seen)
        async with read_transaction(backend) as tx:
            rows = await backend.memories.list_pending_embeddings(
                tx, after_id=cursor.after_id, limit=size, skip_blank=recovery
            )
        if not rows:
            cursor.after_id = None
            break
        seen += len(rows)
        texts = [embeddable_text(row) for row in rows]
        work = [(row, text) for row, text in zip(rows, texts) if text.strip()]
        result["blank"] += len(rows) - len(work)
        cursor.after_id = str(rows[-1]["id"])
        if not work:
            continue
        vectors = list(await embed_batch([text for _, text in work]))
        if len(vectors) != len(work):
            raise RuntimeError(f"the embedder returned {len(vectors)} vectors for {len(work)} texts")
        for (row, _), vector in zip(work, vectors):
            if not vector:
                result["failed"] += 1
                continue
            problem = unusable_vector(vector, dim, spaces)
            if problem is not None:
                raise RuntimeError(f"{problem}; no more vectors were stored")
            if not spaces:
                identity = vector_identity(vector)
                spaces = (str(vector_space(identity.model, identity.model_version)),)
            try:
                stored = await _store(backend, row, vector)
            except VectorRefused:
                # Every later vector of this model or width would be refused too.
                raise
            except Exception as exc:  # noqa: BLE001 - one row must not end the run; it is counted and reported
                result["failed"] += 1
                logger.warning("[backfill] %s was not stored: %s", row["id"], type(exc).__name__)
                continue
            result["embedded" if stored else "superseded"] += 1
        empty_pages = 0 if any(vectors) else empty_pages + 1
        if empty_pages >= _MAX_EMPTY_PAGES:
            result["stopped"] = True
            logger.error("[backfill] the embedder returned no vectors for %d pages; stopping", empty_pages)
            break
    if not recovery:
        async with read_transaction(backend) as tx:
            result["pending"] = await backend.memories.count_pending_embeddings(tx)
    return result
