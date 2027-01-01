"""Give the model fetch the store functions it uses to complete a store.

Imported for its effect by the API application.
"""

from __future__ import annotations

from typing import Any

from mnemos.domain import embedding_backfill
from mnemos.domain.federation import local_embed
from mnemos.persistence import stored_width
from mnemos.runtime import embed_model_fetch


async def _backfill(backend: Any, **kwargs: Any) -> Any:
    return await embedding_backfill.backfill_embeddings(backend, **kwargs)


embed_model_fetch.register_store_access(
    embed_model_fetch.StoreAccess(
        backfill=_backfill,
        new_cursor=lambda: local_embed.PendingEmbeddingCursor(),
        read_transaction=lambda backend: stored_width.read_transaction(backend),
    )
)
