from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from mnemos.api.routes import intake
from mnemos.core.auth_context import UserContext
from mnemos.mcp.tools import intake as mcp_intake


def _user(role="user", namespace="team", user_id="alice"):
    return UserContext(user_id=user_id, group_ids=[], role=role, namespace=namespace, authenticated=True)


def test_rest_namespace_fence():
    with pytest.raises(HTTPException) as error:
        intake._scope(_user(), "other")
    assert error.value.status_code == 403
    assert intake._scope(_user(), None) == "team"
    assert intake._scope(_user("root"), "other") == "other"


def test_rest_owner_fence():
    with pytest.raises(HTTPException) as error:
        intake._owns(SimpleNamespace(owner_id="bob"), _user())
    assert error.value.status_code == 404


def test_mcp_requires_principal_for_explicit_namespace(monkeypatch):
    monkeypatch.setattr(mcp_intake, "user_from_context", lambda: None)
    with pytest.raises(ValueError):
        mcp_intake._namespace("team")
    assert mcp_intake._namespace(None) is None


def test_mcp_namespace_fence(monkeypatch):
    monkeypatch.setattr(mcp_intake, "user_from_context", lambda: _user())
    with pytest.raises(ValueError):
        mcp_intake._namespace("other")
    assert mcp_intake._namespace(None) == "team"


def test_pull_honors_kill_switch_before_backend(monkeypatch):
    monkeypatch.setattr(intake, "intake_enabled", lambda: False)
    with pytest.raises(HTTPException) as error:
        import asyncio

        asyncio.run(intake.pull_source("source", _user()))
    assert error.value.status_code == 409


def test_path_reading_connector_is_root_only():
    with pytest.raises(HTTPException) as error:
        intake._require_connector_allowed(_user(), "local_directory")
    assert error.value.status_code == 403
    intake._require_connector_allowed(_user("root"), "local_directory")
    intake._require_connector_allowed(_user(), "single_url")


def test_missing_writer_is_not_reported_as_disabled():
    import asyncio

    with pytest.raises(intake._WriterUnavailable):
        asyncio.run(intake._MissingWriter().write_intake_memory())


def test_non_root_listing_fills_pages_across_other_owners(monkeypatch):
    import asyncio
    from contextlib import asynccontextmanager

    rows = [
        SimpleNamespace(
            source_id=f"s{i:02d}",
            created_at=f"2026-01-01T00:00:{i:02d}.000000Z",
            owner_id="alice" if i % 3 == 0 else "bob",
        )
        for i in range(30)
    ]

    class Repo:
        async def list_sources(self, tx, *, namespace, after, limit, **_):
            start = (
                0
                if after is None
                else next(i for i, r in enumerate(rows) if (r.created_at, r.source_id) == tuple(after)) + 1
            )
            return rows[start : start + limit]

    class Backend:
        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def no_rls(*_a, **_k):
        return None

    monkeypatch.setattr(intake, "_backend", lambda: (Backend(), Repo()))
    monkeypatch.setattr(intake, "maybe_set_pg_rls", no_rls)
    monkeypatch.setattr(intake, "_item", lambda row: {"source_id": row.source_id, "owner_id": row.owner_id})
    first = asyncio.run(intake.list_sources(limit=4, after=None, namespace=None, user=_user()))
    assert [r["source_id"] for r in first["sources"]] == ["s00", "s03", "s06", "s09"]
    assert first["next"] is not None
    second = asyncio.run(intake.list_sources(limit=4, after=first["next"], namespace=None, user=_user()))
    assert [r["source_id"] for r in second["sources"]] == ["s12", "s15", "s18", "s21"]
