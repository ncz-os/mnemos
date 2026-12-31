"""Persistence adapters used by the source intake pipeline."""

from __future__ import annotations

import json
from typing import Any

from mnemos.domain.deletion_fence import assert_no_active_deletion
from mnemos.domain.memory_origin import validate_origin


def _plain(value: Any) -> Any:
    """Make a decision payload canonicalizable: bytes become text, containers are walked."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            return raw.hex()
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


class IntakeWriters:
    """Write intake memories and decisions through the backend's repositories."""

    def __init__(self, backend: Any) -> None:
        self.backend = backend

    async def write_intake_memory(
        self,
        tx: Any,
        *,
        memory_id: bytes,
        content: str,
        namespace: str,
        owner_id: str,
        origin: dict[str, Any],
    ) -> None:
        """Insert an ordinary memory with the same reserved origin metadata as REST create."""
        memory_id_str = memory_id.decode("utf-8") if isinstance(memory_id, bytes) else str(memory_id)
        origin_value = validate_origin(origin)
        metadata = {"origin": origin_value}
        # A pull runs unattended, so its scope is checked with every write.
        await assert_no_active_deletion(self.backend, owner_id=owner_id, namespace=namespace, tx=tx)
        await self.backend.memories.insert_memory(
            tx,
            memory_id=memory_id_str,
            content=content,
            category="raw",
            subcategory=None,
            metadata_json=json.dumps(metadata, ensure_ascii=False),
            quality_rating=75,
            owner_id=owner_id,
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            embedding=None,
            created=None,
            updated=None,
        )

    async def write_intake_audit(self, tx: Any, *, op: str, payload: dict[str, Any]) -> None:
        """Append an intake decision to the existing signed per-memory audit chain."""
        from mnemos.audit.route_helper import write_audit_entry
        from mnemos.core.config import audit_chain_enabled_flag, get_settings

        if not audit_chain_enabled_flag() or self.backend.audit_chain is None:
            return
        # Intake decisions have their own stable operation vocabulary. The
        # existing chain API stores each event against a deterministic key for
        # the source and signs the decision payload as metadata.
        payload = _plain(payload)
        source_id = str(payload.get("source_id", "source-intake"))
        key = "intake:" + source_id
        settings = get_settings()
        # memory_audit_chain's existing operation constraint is limited to
        # memory mutations. Preserve the intake operation in the signed
        # metadata while using the chain's accepted create operation.
        await write_audit_entry(
            self.backend,
            tx,
            op="create",
            memory_id_str=key,
            content="",
            category="source_intake",
            subcategory=op,
            metadata={"intake": {**payload, "op": op}},
            embedding=None,
            writer_id="source-intake",
            session_secret=(settings.server.session_secret or "").encode("utf-8"),
            owner_id=None,
            namespace=None,
            permission_mode=600,
        )
