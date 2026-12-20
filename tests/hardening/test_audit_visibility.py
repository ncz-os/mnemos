import tempfile
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from fastapi import HTTPException
from mnemos.api.dependencies import UserContext
from mnemos.api.routes import audit


@pytest.mark.asyncio
@pytest.mark.parametrize("sealed", [False, True])
async def test_validate_inclusion_memory_visibility(monkeypatch, sealed):
    @asynccontextmanager
    async def transaction():
        yield SimpleNamespace()

    repository = SimpleNamespace(
        get_audit_entry_by_id=AsyncMock(
            return_value={"memory_id": b"0" * 16, "global_root": b"1" * 32 if sealed else None}
        ),
        list_window_entries=AsyncMock(return_value=[]),
    )
    memories = SimpleNamespace(get_memory_by_audit_key=AsyncMock(return_value=None))
    backend = SimpleNamespace(transactional=transaction, audit_chain=repository, memories=memories)
    monkeypatch.setattr(audit, "_require_audit_backend", lambda: backend)
    monkeypatch.setattr(audit, "audit_chain_enabled", lambda: True)
    monkeypatch.setattr(audit, "maybe_set_pg_rls", AsyncMock())
    user = UserContext(user_id="reader", namespace="default", role="user", group_ids=[], authenticated=True)
    with pytest.raises(HTTPException) as error:
        await audit.audit_inclusion_proof(entry_id="00" * 16, user=user)
    assert error.value.status_code == 404
    repository.list_window_entries.assert_not_awaited()


@pytest.mark.asyncio
async def test_resolve_visible_audit_key():
    """Resolving an audit key is a bounded per-engine lookup.

    The abstract base only *declares* the method, so this drives a concrete
    engine (SQLite, always available) and checks the contract: the row the
    reader can see comes back, a key for an invisible row does not, and the
    visibility filter reaches the engine rather than being dropped on the
    way in — a permissive filter must see what a narrow one cannot.
    """
    from pathlib import Path

    from mnemos.audit.route_helper import memory_id_to_audit_bytes
    from mnemos.persistence.base import MemoryRepository
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.persistence.visibility import VisibilityFilter

    assert "get_memory_by_audit_key" in MemoryRepository.__abstractmethods__

    def filter_for(user_id: str, namespace: str) -> VisibilityFilter:
        return VisibilityFilter.for_read(
            SimpleNamespace(user_id=user_id, namespace=namespace, role="user", group_ids=[], authenticated=True),
            namespace=namespace,
        )

    memory_id = "audit-visibility-sample"
    digest = memory_id_to_audit_bytes(memory_id)
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8, db2_dialect="compat"))
    backend = SqliteBackend(Path(tempfile.mkdtemp()) / "audit-visibility.db", settings)
    await backend.open()
    try:
        async with backend.transactional() as tx:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            await backend.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content="audit visibility sample",
                category="contract",
                subcategory=None,
                metadata_json="{}",
                quality_rating=3,
                owner_id="owner",
                namespace="default",
                permission_mode=0,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=now,
                updated=now,
            )
        async with backend.transactional() as tx:
            visible = await backend.memories.get_memory_by_audit_key(
                tx, digest, visibility=filter_for("owner", "default")
            )
            hidden = await backend.memories.get_memory_by_audit_key(
                tx, digest, visibility=filter_for("owner", "other-namespace")
            )
        assert visible is not None and visible["id"] == memory_id
        assert hidden is None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_return_authorized_inclusion(monkeypatch):
    from mnemos.audit.crypto import merkle_leaf, verify_inclusion

    @asynccontextmanager
    async def transaction():
        yield SimpleNamespace()

    entry = b"0" * 16
    signature = b"1" * 64
    root = merkle_leaf(entry, signature)
    row = {"entry_id": entry, "signature": signature, "memory_id": b"2" * 16, "global_root": root}
    repository = SimpleNamespace(
        get_audit_entry_by_id=AsyncMock(return_value=row), list_window_entries=AsyncMock(return_value=[row])
    )
    backend = SimpleNamespace(
        transactional=transaction,
        audit_chain=repository,
        memories=SimpleNamespace(get_memory_by_audit_key=AsyncMock(return_value={"id": "sample"})),
    )
    monkeypatch.setattr(audit, "_require_audit_backend", lambda: backend)
    monkeypatch.setattr(audit, "audit_chain_enabled", lambda: True)
    monkeypatch.setattr(audit, "maybe_set_pg_rls", AsyncMock())
    user = UserContext(user_id="reader", namespace="default", role="user", group_ids=[], authenticated=True)
    result = await audit.audit_inclusion_proof(entry_id=entry.hex(), user=user)
    assert result["leaf_hash"] == root.hex()
    assert verify_inclusion(root, [], root)
