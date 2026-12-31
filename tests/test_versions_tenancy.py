"""Tenancy coverage for numbered history routes."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from mnemos.api.dependencies import UserContext
from mnemos.api.routes import versions as versions_handler

from mnemos.persistence.sqlite import SqliteBackend

_LIVE_NS = "acme-ns"


def _live_settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=8))


class _LiveBackend:
    """Wrap a real SqliteBackend in the facade shape the routes call."""

    def __init__(self, backend: SqliteBackend):
        self._backend = backend

    def transactional(self, **_kwargs):
        return self._backend.transactional()

    @property
    def memories(self):
        return self._backend.memories

    @property
    def memory_versions(self):
        return self._backend.memory_versions


def _install_live_backend(monkeypatch, tmp_path, *, memory_id: str = "mem-live") -> _LiveBackend:
    backend = SqliteBackend(tmp_path / "versions-route.db", _live_settings())

    async def _seed() -> None:
        await backend.open()
        async with backend.transactional() as tx:
            conn = backend.memory_versions._conn(tx)
            await conn.execute(
                "INSERT INTO memories (id, content, owner_id, namespace, permission_mode) "
                "VALUES (?, ?, 'alice', ?, 644)",
                (memory_id, "live v2", _LIVE_NS),
            )
            for version_id, num, content, ns, mode, branch in (
                ("lv-1", 1, "live v1", _LIVE_NS, 600, "main"),
                ("lv-2", 2, "live v2", _LIVE_NS, 644, "main"),
                ("lv-f1", 1, "branch work", _LIVE_NS, 600, "feature-branch"),
                ("lv-v1", 3, "vaulted secret", "vault", 644, "main"),
            ):
                await conn.execute(
                    "INSERT INTO memory_versions (id, memory_id, version_num, content, category, "
                    "owner_id, namespace, permission_mode, branch) "
                    "VALUES (?, ?, ?, ?, 'solutions', 'alice', ?, ?, ?)",
                    (version_id, memory_id, num, content, ns, mode, branch),
                )
            await conn.commit()

    asyncio.run(_seed())
    wrapper = _LiveBackend(backend)

    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", wrapper)
    return wrapper


def _live_alice() -> UserContext:
    return UserContext(
        user_id="alice", group_ids=[], role="user",
        namespace=_LIVE_NS, authenticated=True,
    )


def _live_bob() -> UserContext:
    return UserContext(
        user_id="bob", group_ids=[], role="user",
        namespace=_LIVE_NS, authenticated=True,
    )


def _live_root() -> UserContext:
    return UserContext(
        user_id="admin", group_ids=[], role="root",
        namespace=_LIVE_NS, authenticated=True,
    )


def test_live_list_versions_route_is_backend_neutral(monkeypatch, tmp_path):
    """list_versions serves ordered snapshots from SQLite, never a 503."""
    _install_live_backend(monkeypatch, tmp_path)

    rows = asyncio.run(versions_handler.list_versions("mem-live", branch="main", user=_live_alice()))

    assert [r.version_num for r in rows] == [1, 2]
    feature = asyncio.run(
        versions_handler.list_versions("mem-live", branch="feature-branch", user=_live_alice())
    )
    assert [r.version_num for r in feature] == [1]
    assert [r.version_num for r in rows] == [1, 2], "main read must not include branch work"


def test_live_get_version_route_does_not_leak_private_snapshot(monkeypatch, tmp_path):
    """Bob (never the owner) cannot open the pre-flip private snapshot."""
    _install_live_backend(monkeypatch, tmp_path)

    with pytest.raises(HTTPException) as exc:
        asyncio.run(versions_handler.get_version("mem-live", 1, branch="main", user=_live_bob()))
    assert exc.value.status_code == 404

    version = asyncio.run(versions_handler.get_version("mem-live", 2, branch="main", user=_live_bob()))
    assert version.version_num == 2


def test_live_diff_route_404s_on_an_unreadable_side(monkeypatch, tmp_path):
    """The diff route omits a snapshot the caller cannot read directly."""
    _install_live_backend(monkeypatch, tmp_path)

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            versions_handler.diff_versions(
                "mem-live", from_version=1, to_version=2, branch="main", user=_live_bob()
            )
        )
    assert exc.value.status_code == 404

    diff = asyncio.run(
        versions_handler.diff_versions(
            "mem-live", from_version=1, to_version=2, branch="main", user=_live_alice()
        )
    )
    assert "-live v1" in diff.diff
    assert "+live v2" in diff.diff


def test_live_vault_snapshot_is_not_found_on_history_routes(monkeypatch, tmp_path):
    """A vault-namespace snapshot is outside the history read envelope.

    Version history subtracts the vault for every caller, root included:
    the explicit credential fetch is ``GET /v1/memories/{id}``, not the
    history routes, so a vault snapshot 404s instead of returning a
    plaintext row.
    """
    _install_live_backend(monkeypatch, tmp_path)

    for user in (_live_alice(), _live_root()):
        with pytest.raises(HTTPException) as exc:
            asyncio.run(versions_handler.get_version("mem-live", 3, branch="main", user=user))
        assert exc.value.status_code == 404
        listed = asyncio.run(versions_handler.list_versions("mem-live", branch="main", user=user))
        assert 3 not in [r.version_num for r in listed]


def test_live_history_route_foreign_namespace_is_not_found(monkeypatch, tmp_path):
    """A caller pinned to another namespace 404s on the tenancy gate."""
    _install_live_backend(monkeypatch, tmp_path)
    stranger = UserContext(
        user_id="eve", group_ids=[], role="user",
        namespace="other-ns", authenticated=True,
    )

    with pytest.raises(HTTPException) as exc:
        asyncio.run(versions_handler.list_versions("mem-live", branch="main", user=stranger))
    assert exc.value.status_code == 404
