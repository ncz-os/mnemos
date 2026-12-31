"""Who can read a memory's versions: one contract on every engine.

Version reads decide access from the values recorded on the version itself:
its owner, its namespace, its access mode and the group it was taken under,
plus any grant on the memory. This contract writes the same history through
``MemoryRepository`` on every engine and reads it back as four callers:

* the owner reads every version;
* a member of the memory's group reads the versions taken while the group
  could read (mode 640 or wider) and the world-readable ones;
* a member of some other group, and a caller with no group, read only the
  world-readable versions;
* a caller in another namespace reads nothing;
* a version that is group-readable but carries no group is read by its
  owner only;
* a grant on the memory lets the named caller read its whole history
  through the ``VersionRepository`` reads.

``list_memory_versions``, ``get_memory_version`` and
``fetch_version_contents`` (the ``VersionRepository`` reads behind the
version routes) and ``fetch_memory_versions`` / ``fetch_memory_version`` (the
``MemoryRepository`` reads behind the MCP tools) must all give the same
answer for owner, group and world access. Grants are checked on the
``VersionRepository`` reads only: the ``MemoryRepository`` reads on MySQL and
MariaDB do not consult ``memory_acl``.

Runs on SQLite always and on each engine whose DSN variable is set (see
``tests/persistence/test_memory_origin_contract.py`` for the fixture and the
variable names). Row ids carry a per-run tag and every row is deleted in a
``finally`` block.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence._test_purge import purge_owned_memories
from tests.persistence.test_memory_origin_contract import (
    _memory_kwargs,
    _sql,
    _vis,
    live_backend as live_backend,
)

_RUN_TAG = uuid.uuid4().hex[:12]

OWNER = f"vis-owner-{_RUN_TAG}"
MEMBER = f"vis-member-{_RUN_TAG}"
OUTSIDER = f"vis-outsider-{_RUN_TAG}"
STRANGER = f"vis-stranger-{_RUN_TAG}"
GRANTEE = f"vis-grantee-{_RUN_TAG}"
GROUP = f"vis-team-{_RUN_TAG}"
OTHER_GROUP = f"vis-other-team-{_RUN_TAG}"
NS = f"vis-ns-{_RUN_TAG}"
OTHER_NS = f"vis-other-ns-{_RUN_TAG}"


def _memory_id(name: str) -> str:
    return f"vsn-{_RUN_TAG}-vis-{name}"


def _caller(user_id: str, groups: tuple[str, ...] = (), namespace: str = NS) -> tuple[VisibilityFilter, UserContext]:
    """The same caller in the two shapes the version reads accept."""
    visibility = VisibilityFilter(VisibilityScope.READABLE, user_id, groups, namespace)
    user = UserContext(user_id=user_id, group_ids=list(groups), role="user", namespace=namespace, authenticated=True)
    return visibility, user


async def _insert(backend: Any, memory_id: str, *, permission_mode: int = 600, namespace: str = NS) -> None:
    kwargs = {
        **_memory_kwargs(memory_id, {"k": "v"}, content="text 1"),
        "owner_id": OWNER,
        "namespace": namespace,
        "permission_mode": permission_mode,
    }
    async with backend.transactional() as tx:
        assert await backend.memories.insert_memory(tx, **kwargs) == "INSERT 0 1"


async def _update(backend: Any, memory_id: str, fields: dict[str, Any]) -> None:
    async with backend.transactional() as tx:
        assert await backend.memories.update_memory(tx, memory_id, visibility=_vis(), fields=fields) is not None


async def _recorded(backend: Any, memory_id: str) -> list[tuple[int, int, str | None]]:
    """``(version_num, permission_mode, group_id)`` as stored, oldest first."""
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT version_num, permission_mode, group_id FROM memory_versions "
            "WHERE memory_id = ? ORDER BY version_num",
            memory_id,
        )
    return [(int(r["version_num"]), int(r["permission_mode"]), r["group_id"]) for r in rows]


async def _readable(
    backend: Any, memory_id: str, caller: tuple[VisibilityFilter, UserContext], *, memory_reads: bool = True
) -> list[int]:
    """Version numbers the caller can read, checked on every read path."""
    visibility, user = caller
    numbers = [n for n, _, _ in await _recorded(backend, memory_id)]
    assert numbers, "the memory has no recorded versions"
    versions = backend.memory_versions
    async with backend.transactional() as tx:
        listed = [int(r["version_num"]) for r in await versions.list_memory_versions(tx, memory_id, "main", visibility)]
        fetched = []
        for number in numbers:
            row = await versions.get_memory_version(tx, memory_id, number, "main", visibility)
            if row is not None:
                assert int(row["version_num"]) == number
                fetched.append(number)
        contents = [
            int(r["version_num"])
            for r in await versions.fetch_version_contents(tx, memory_id, numbers, "main", visibility)
        ]
        logged, logged_one = listed, listed
        if memory_reads:
            logged = [
                int(r["version_num"]) for r in await backend.memories.fetch_memory_versions(tx, memory_id, "main", user)
            ]
            logged_one = []
            for number in numbers:
                row = await backend.memories.fetch_memory_version(tx, memory_id, number, "main", user)
                if row is not None:
                    logged_one.append(number)
    assert fetched == listed, "get_memory_version disagrees with list_memory_versions"
    assert contents == listed, "fetch_version_contents disagrees with list_memory_versions"
    assert logged == listed, "fetch_memory_versions disagrees with list_memory_versions"
    assert logged_one == listed, "fetch_memory_version disagrees with list_memory_versions"
    return listed


async def _grant_read(backend: Any, memory_id: str, principal: str) -> None:
    # Written directly: SQLite has the table but no grant repository.
    await _sql(
        backend,
        "INSERT INTO memory_acl (memory_id, principal, perm, granted_by) VALUES (?, ?, ?, ?)",
        (memory_id, principal, 4, OWNER),
    )


async def _purge(backend: Any, *memory_ids: str) -> None:
    for memory_id in memory_ids:
        await _sql(backend, "DELETE FROM memory_acl WHERE memory_id = ?", (memory_id,))
    await purge_owned_memories(_sql, backend, ids=list(memory_ids))


@pytest.mark.asyncio
async def test_version_reads_follow_owner_group_and_world_access(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("grouped")
    await _purge(backend, memory_id)
    try:
        # 1: private, taken before the memory had a group.
        await _insert(backend, memory_id)
        await _sql(backend, "UPDATE memories SET group_id = ? WHERE id = ?", (GROUP, memory_id))
        # 2: group-readable. 3: world-readable. 4: private again.
        await _update(backend, memory_id, {"permission_mode": 640, "content": "text 2"})
        await _update(backend, memory_id, {"permission_mode": 644})
        await _update(backend, memory_id, {"permission_mode": 600, "content": "text 4"})

        assert await _recorded(backend, memory_id) == [
            (1, 600, None),
            (2, 640, GROUP),
            (3, 644, GROUP),
            (4, 600, GROUP),
        ]

        assert await _readable(backend, memory_id, _caller(OWNER)) == [1, 2, 3, 4]
        assert await _readable(backend, memory_id, _caller(MEMBER, (GROUP,))) == [2, 3]
        assert await _readable(backend, memory_id, _caller(MEMBER, (OTHER_GROUP, GROUP))) == [2, 3]
        assert await _readable(backend, memory_id, _caller(OUTSIDER, (OTHER_GROUP,))) == [3]
        assert await _readable(backend, memory_id, _caller(STRANGER)) == [3]
        # The namespace is part of the answer for every caller, the owner included.
        assert await _readable(backend, memory_id, _caller(MEMBER, (GROUP,), OTHER_NS)) == []
        assert await _readable(backend, memory_id, _caller(OWNER, (), OTHER_NS)) == []
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_group_readable_version_without_a_group_is_owner_only(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("ungrouped")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id, permission_mode=640)
        assert await _recorded(backend, memory_id) == [(1, 640, None)]
        assert await _readable(backend, memory_id, _caller(OWNER)) == [1]
        assert await _readable(backend, memory_id, _caller(MEMBER, (GROUP,))) == []
        assert await _readable(backend, memory_id, _caller(STRANGER)) == []
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_version_written_without_a_group_takes_the_memory_group(live_backend: Any) -> None:  # noqa: F811
    """``insert_memory_version`` with no group records the memory's group."""
    backend = live_backend
    memory_id = _memory_id("explicit")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        await _sql(backend, "UPDATE memories SET group_id = ? WHERE id = ?", (GROUP, memory_id))
        common = dict(
            memory_id=memory_id,
            content="explicit text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            verbatim_content=None,
            owner_id=OWNER,
            namespace=NS,
            permission_mode=640,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            snapshot_at=None,
            snapshot_by=OWNER,
            change_type="update",
            parent_version_id=None,
            branch="main",
            merge_parents=[],
        )
        async with backend.transactional() as tx:
            await backend.memory_versions.insert_memory_version(
                tx, version_id=str(uuid.uuid4()), version_num=2, commit_hash=uuid.uuid4().hex, **common
            )
            await backend.memory_versions.insert_memory_version(
                tx,
                version_id=str(uuid.uuid4()),
                version_num=3,
                commit_hash=uuid.uuid4().hex,
                group_id=OTHER_GROUP,
                **common,
            )
        assert await _recorded(backend, memory_id) == [(1, 600, None), (2, 640, GROUP), (3, 640, OTHER_GROUP)]
        assert await _readable(backend, memory_id, _caller(OWNER)) == [1, 2, 3]
        assert await _readable(backend, memory_id, _caller(MEMBER, (GROUP,))) == [2]
        assert await _readable(backend, memory_id, _caller(OUTSIDER, (OTHER_GROUP,))) == [3]
        assert await _readable(backend, memory_id, _caller(STRANGER)) == []
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_grant_on_the_memory_opens_its_history_to_the_grantee(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("granted")
    await _purge(backend, memory_id)

    async def readable(caller: tuple[VisibilityFilter, UserContext]) -> list[int]:
        return await _readable(backend, memory_id, caller, memory_reads=False)

    try:
        await _insert(backend, memory_id)
        await _update(backend, memory_id, {"content": "text 2"})
        assert await readable(_caller(GRANTEE)) == []
        await _grant_read(backend, memory_id, f"user:{GRANTEE}")
        assert await readable(_caller(GRANTEE)) == [1, 2]
        assert await readable(_caller(STRANGER)) == []
        # A grant does not cross the namespace.
        assert await readable(_caller(GRANTEE, (), OTHER_NS)) == []
        await _grant_read(backend, memory_id, f"group:{GROUP}")
        assert await readable(_caller(MEMBER, (GROUP,))) == [1, 2]
        assert await readable(_caller(OUTSIDER, (OTHER_GROUP,))) == []
    finally:
        await _purge(backend, memory_id)
