"""Compressed-variant text on import, shared by the MPF and bundle importers."""

from __future__ import annotations

from typing import Any, Optional

from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.core.secret_detection import redact

REDACTED_VARIANT = "[REDACTED]"


def compressed_content_for_import(
    compressed_content: Any,
    *,
    trusted_restore: bool,
    namespace: str,
    classified_at: str,
    memory_id: Optional[str],
) -> Any:
    """The variant text to store for one imported compression row.

    A trusted restore stores what the file holds: it reproduces the source
    store, including variants of vault memories. Every other import passes
    the text through the same classification a normal write gets; a variant
    the classifier would vault is replaced whole and one with redactable
    spans has those spans masked, because a variant row has no namespace of
    its own to move into the vault.
    """
    if trusted_restore or not compressed_content:
        return compressed_content
    classified = classify_persisted_text_fields(
        compressed_content=str(compressed_content),
        metadata={},
        namespace=namespace,
        classified_at=classified_at,
        memory_id=memory_id,
    )
    if classified.vaulted:
        return REDACTED_VARIANT
    spans = classified.redact_fields.get("compressed_content")
    if spans:
        return redact(str(compressed_content), spans)
    return compressed_content
