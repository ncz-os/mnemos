"""Exercise the same supersession transaction against every engine."""

from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.routes import memories
from mnemos.domain.memory_origin import normalize_stored_metadata
from mnemos.domain.models import MemorySupersessionRequest, row_to_memory
from mnemos.persistence.supersession import SupersessionConflict, SupersessionForbidden
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.persistence._test_purge import purge_owned_memories
from tests.persistence.test_memory_origin_contract import (
    _memory_kwargs,
    _sql,
    live_backend as live_backend,
)


@pytest.mark.asyncio
async def test_supersession(live_backend, monkeypatch):  # noqa: F811
    backend = live_backend
    tag = uuid4().hex[:12]
    old, new, foreign, private = [f"sup-{tag}-{label}" for label in ("old", "new", "foreign", "private")]
    namespace = "supersession-" + uuid4().hex[:12]
    owner = "alice"
    visibility = VisibilityFilter(VisibilityScope.OWN_ONLY, owner, (), namespace)
    repo = backend.memories
    user = UserContext(user_id=owner, namespace=namespace, role="user", group_ids=[], authenticated=True)
    monkeypatch.setattr(memories, "_backend_or_503", lambda: backend)
    publish_event = AsyncMock()
    monkeypatch.setattr("mnemos.nats.publish_event", publish_event)
    app = FastAPI()
    app.include_router(memories.router)
    app.dependency_overrides[get_current_user] = lambda: user
    try:
        async with backend.transactional() as tx:
            for mid, ns, writer in (
                (old, namespace, owner),
                (new, namespace, owner),
                (foreign, "foreign-" + namespace, owner),
                (private, namespace, "bob"),
            ):
                kwargs = _memory_kwargs(mid, {"keep": True}, content=f"supersession test {mid}")
                await repo.insert_memory(tx, **{**kwargs, "namespace": ns, "owner_id": writer})
            versions_before = await backend.memory_versions.list_memory_versions(tx, old, "main", visibility)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for target, code in ((old, 409), (foreign, 403), (private, 403), (str(uuid4()), 404)):
                response = await client.post(f"/v1/memories/{old}/supersede", json={"superseded_by": target})
                assert response.status_code == code
            response = await client.post(f"/v1/memories/{uuid4()}/supersede", json={"superseded_by": new})
            assert response.status_code == 404
            response = await client.post(
                f"/v1/memories/{old}/supersede",
                json={"superseded_by": new, "reason": "x" * 1001},
            )
            assert response.status_code == 422

        request = MemorySupersessionRequest(superseded_by=new, reason="new decision")
        item = await memories.supersede_memory(old, request, user)
        assert item.superseded_by == new
        assert item.superseded_at
        assert item.superseded_reason == request.reason
        repeated = await memories.supersede_memory(old, request.model_copy(update={"reason": "ignored"}), user)
        assert repeated.superseded_at == item.superseded_at
        assert repeated.superseded_reason == request.reason
        publish_event.assert_awaited_once()
        subject, event = publish_event.await_args.args
        assert subject == f"mnemos.memory.superseded.{namespace}"
        assert event["memory_id"] == old
        assert event["superseded_by"] == new
        async with backend.transactional() as tx:
            with pytest.raises(SupersessionConflict):
                await repo.supersede_memory(tx, new, old, None, owner, visibility=visibility)
            with pytest.raises(SupersessionForbidden):
                await repo.supersede_memory(tx, old, private, None, owner, visibility=visibility)
            row = await repo.get_memory(tx, old, visibility=visibility)
            assert row_to_memory(row).superseded_by == new
            metadata = normalize_stored_metadata(row["metadata"])
            assert metadata["keep"] is True
            assert metadata["supersession"] == {
                "by": new,
                "at": metadata["supersession"]["at"],
                "reason": request.reason,
                "actor": owner,
            }
            versions = await backend.memory_versions.list_memory_versions(tx, old, "main", visibility)
            assert len(versions) == len(versions_before) + 1
            assert versions[-1]["snapshot_by"] == owner
            heads = await backend.memory_branches.fetch_memory_branch_heads(tx, [old])
            head = next(row["head_version_id"] for row in heads if row["branch"] == "main")
            snapshot = await backend.memory_versions.fetch_memory_version_by_id(tx, str(head))
            assert normalize_stored_metadata(snapshot["metadata"])["commit_message"] == f"superseded by {new}"
            for exclude in (False, True):
                listed, total = await repo.list_memories(
                    tx,
                    visibility=visibility,
                    limit=10,
                    offset=0,
                    exclude_superseded=exclude,
                )
                searched = await repo.fts_search(
                    tx,
                    query="supersession",
                    visibility=visibility,
                    limit=10,
                    exclude_superseded=exclude,
                )
                expected = {new} if exclude else {old, new}
                assert total == len(expected)
                for rows in (listed, searched):
                    assert {r["id"] for r in rows} == expected
                    for r in rows:
                        result = row_to_memory(r)
                        assert result.superseded_by == (new if r["id"] == old else None)
                        assert result.superseded_reason == (request.reason if r["id"] == old else None)
                        assert bool(result.superseded_at) == (r["id"] == old)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.delete(f"/v1/memories/{old}/supersede")
            assert response.status_code == 200
            assert response.json()["superseded_by"] is None
        cleared = await memories.unsupersede_memory(old, user)
        assert cleared.superseded_by is None
        assert cleared.superseded_at is None
        assert cleared.superseded_reason is None
        assert cleared.metadata == {"keep": True}
        async with backend.transactional() as tx:
            versions = await backend.memory_versions.list_memory_versions(tx, old, "main", visibility)
            assert len(versions) == len(versions_before) + 2
            await repo.update_memory(tx, old, visibility=visibility, fields={"consolidated_into": new})
        cleared = await memories.unsupersede_memory(old, user)
        assert cleared.superseded_by is None
    finally:
        await purge_owned_memories(_sql, backend, ids=[old, new, foreign, private])
