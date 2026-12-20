"""Contract suite for NG2-MN-018: VersionRepository history reads.

``VersionRepository`` historically exposed only export/insert/fetch-by-id,
so ``GET .../versions`` and ``GET .../versions/{n}`` hand-rolled Postgres
SQL in the route (503 on every other backend). This suite pins the new
ABC surface:

* ``list_memory_versions(tx, memory_id, branch, visibility)`` returns
  version summaries ordered by ``version_num`` ASC;
* ``get_memory_version(tx, memory_id, version_num, branch, visibility)``
  returns the row or ``None``;
* both honour the per-snapshot visibility predicate: a snapshot that was
  private at v1 stays hidden to a non-owner even after a later public
  flip of the live memory (v2 world-readable).

The fake connection below emulates the Postgres predicate in Python so
the suite runs with no live database: it applies owner/world/group/ACL
filtering exactly when the emitted SQL carries the visibility clause,
and returns every row when it does not (the root path). A row is only
returned when the SQL the repository generated authorizes it.
"""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.persistence.base import VersionRepository
from mnemos.persistence.postgres import (
    PostgresMemoryRepository,
    PostgresTransaction,
    PostgresVersionRepository,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope


def _alice() -> UserContext:
    return UserContext(
        user_id="alice", group_ids=[], role="user",
        namespace="alice-ns", authenticated=True,
    )


def _bob() -> UserContext:
    return UserContext(
        user_id="bob", group_ids=[], role="user",
        namespace="alice-ns", authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin", group_ids=[], role="root",
        namespace="default", authenticated=True,
    )


def _row(version_num: int, *, owner_id: str = "alice", permission_mode: int = 600) -> dict:
    return {
        "id": f"v{version_num}-id",
        "memory_id": "mem-1",
        "version_num": version_num,
        "content": f"content v{version_num}",
        "category": "solutions",
        "subcategory": None,
        "metadata": {"note": f"v{version_num}"},
        "verbatim_content": f"content v{version_num}",
        "owner_id": owner_id,
        "namespace": "alice-ns",
        "permission_mode": permission_mode,
        "group_id": None,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "snapshot_at": datetime(2026, 1, 1, 12, version_num, 0),
        "snapshot_by": owner_id,
        "change_type": "create" if version_num == 1 else "update",
        "branch": "main",
    }


def _readable(user: UserContext) -> VisibilityFilter:
    assert user.role != "root"
    return VisibilityFilter(
        scope=VisibilityScope.READABLE,
        user_id=user.user_id,
        group_ids=tuple(user.group_ids),
        namespace=user.namespace,
    )


def _root_bypass() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


class _FakePGConn:
    """Minimal asyncpg-shaped double that enforces the emitted predicate.

    Candidate rows are fixed; the double evaluates owner/world/group/ACL
    visibility in Python against the caller identity carried in the query
    args — but ONLY when the SQL actually contains the visibility clause.
    SQL without the clause (the root path) returns every candidate, so a
    repository that forgot the predicate would leak the private snapshot
    and fail the suite.
    """

    def __init__(self, rows: list[dict], *, acl: set[tuple[str, str]] | None = None):
        self._rows = rows
        self._acl = acl or set()
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.fetchrow_calls: list[tuple[str, tuple]] = []

    @staticmethod
    def _caller_of(args: tuple, prefix: int) -> tuple[str, list, str]:
        caller = args[prefix]
        groups = list(args[prefix + 1])
        namespace = args[-1]
        return caller, groups, namespace

    def _visible(self, row: dict, caller: str, groups: list, namespace: str) -> bool:
        if row.get("namespace") != namespace:
            return False
        if row.get("owner_id") == caller:
            return True
        mode = row.get("permission_mode") or 0
        if (mode % 10) >= 4:
            return True
        if ((mode // 10) % 10) >= 4 and row.get("group_id") in groups:
            return True
        return (row.get("memory_id"), caller) in self._acl

    def _apply(self, sql: str, args: tuple, candidates: list[dict]) -> list[dict]:
        if "permission_mode % 10" not in sql:
            return sorted(candidates, key=lambda r: r["version_num"])
        if "version_num = ANY(" in sql:
            prefix = 3  # memory_id=$1, nums=$2, branch=$3, vis@$4...
        else:
            prefix = 3 if "version_num = $2" in sql else 2
        caller, groups, namespace = self._caller_of(args, prefix)
        kept = [r for r in candidates if self._visible(r, caller, groups, namespace)]
        return sorted(kept, key=lambda r: r["version_num"])

    async def fetch(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        if "version_num = ANY(" in sql:
            candidates = [
                r for r in self._rows
                if r["memory_id"] == args[0] and r["version_num"] in args[1] and r.get("branch") == args[2]
            ]
            return self._apply(sql, args, candidates)
        candidates = [r for r in self._rows if r["memory_id"] == args[0] and r.get("branch") == args[1]]
        return self._apply(sql, args, candidates)

    async def fetchrow(self, sql: str, *args):
        self.fetchrow_calls.append((sql, args))
        if sql.strip().startswith("SELECT 1 FROM memories"):
            return {"ok": 1} if args[0] == "mem-1" else None
        if sql.strip().startswith("SELECT 1 FROM memory_versions"):
            return {"ok": 1} if any(r["memory_id"] == args[0] for r in self._rows) else None
        candidates = [
            r for r in self._rows
            if r["memory_id"] == args[0] and r["version_num"] == args[1] and r.get("branch") == args[2]
        ]
        kept = self._apply(sql, args, candidates)
        return kept[0] if kept else None


def _tx(conn: _FakePGConn) -> PostgresTransaction:
    return PostgresTransaction(conn, MagicMock())


def _seed() -> list[dict]:
    # v1 was snapshotted while the memory was private (600); v2 after the
    # flip to world-readable (644). Bob was never the owner.
    return [_row(1, permission_mode=600), _row(2, permission_mode=644)]


def test_abc_exposes_history_reads() -> None:
    assert "list_memory_versions" in VersionRepository.__abstractmethods__
    assert "get_memory_version" in VersionRepository.__abstractmethods__
    assert "fetch_version_contents" in VersionRepository.__abstractmethods__
    assert hasattr(PostgresVersionRepository(), "list_memory_versions")
    assert hasattr(PostgresVersionRepository(), "get_memory_version")
    assert hasattr(PostgresVersionRepository(), "fetch_version_contents")


def test_list_returns_ordered_summaries() -> None:
    import asyncio

    conn = _FakePGConn(_seed())
    rows = asyncio.run(
        PostgresVersionRepository().list_memory_versions(_tx(conn), "mem-1", "main", _readable(_alice()))
    )
    assert [r["version_num"] for r in rows] == [1, 2]
    sql = conn.fetch_calls[-1][0]
    assert "ORDER BY version_num ASC" in sql
    assert "memory_id = $1 AND branch = $2" in sql


def test_private_snapshot_stays_hidden_after_public_flip() -> None:
    import asyncio

    repo = PostgresVersionRepository()
    # Bob sees only the world-readable v2, never the private v1.
    conn = _FakePGConn(_seed())
    rows = asyncio.run(repo.list_memory_versions(_tx(conn), "mem-1", "main", _readable(_bob())))
    assert [r["version_num"] for r in rows] == [2]

    # Per-version read agrees: v1 is None for Bob, the row for Alice.
    assert asyncio.run(repo.get_memory_version(_tx(conn), "mem-1", 1, "main", _readable(_bob()))) is None
    v2 = asyncio.run(repo.get_memory_version(_tx(conn), "mem-1", 2, "main", _readable(_bob())))
    assert v2 is not None and v2["version_num"] == 2
    v1 = asyncio.run(repo.get_memory_version(_tx(conn), "mem-1", 1, "main", _readable(_alice())))
    assert v1 is not None and v1["version_num"] == 1


def test_root_sees_every_snapshot() -> None:
    import asyncio

    repo = PostgresVersionRepository()
    conn = _FakePGConn(_seed())
    rows = asyncio.run(repo.list_memory_versions(_tx(conn), "mem-1", "main", _root_bypass()))
    assert [r["version_num"] for r in rows] == [1, 2]
    v1 = asyncio.run(repo.get_memory_version(_tx(conn), "mem-1", 1, "main", _root_bypass()))
    assert v1 is not None and v1["version_num"] == 1


def test_get_missing_version_returns_none() -> None:
    import asyncio

    conn = _FakePGConn(_seed())
    assert (
        asyncio.run(
            PostgresVersionRepository().get_memory_version(
                _tx(conn), "mem-1", 99, "main", _readable(_alice())
            )
        )
        is None
    )


def test_fetch_contents_honours_per_snapshot_visibility() -> None:
    """The diff query omits snapshots the caller could not read directly.

    Bob (never the owner) gets only the world-readable v2, so the route
    404s instead of diffing text he must never see. Alice (owner) and
    root get both sides.
    """
    import asyncio

    repo = PostgresVersionRepository()
    conn = _FakePGConn(_seed())
    bobs = asyncio.run(repo.fetch_version_contents(_tx(conn), "mem-1", [1, 2], "main", _readable(_bob())))
    assert [r["version_num"] for r in bobs] == [2]

    conn = _FakePGConn(_seed())
    alices = asyncio.run(repo.fetch_version_contents(_tx(conn), "mem-1", [1, 2], "main", _readable(_alice())))
    assert [r["version_num"] for r in alices] == [1, 2]

    conn = _FakePGConn(_seed())
    roots = asyncio.run(repo.fetch_version_contents(_tx(conn), "mem-1", [1, 2], "main", _root_bypass()))
    assert [r["version_num"] for r in roots] == [1, 2]
    sql = conn.fetch_calls[-1][0]
    assert "version_num = ANY($2::int[])" in sql


def test_assert_readable_still_gates_live_memory() -> None:
    import asyncio

    conn = _FakePGConn(_seed())
    asyncio.run(PostgresMemoryRepository().assert_memory_readable(_tx(conn), "mem-1", _alice()))
    with pytest.raises(PermissionError):
        asyncio.run(PostgresMemoryRepository().assert_memory_readable(_tx(conn), "nope", _alice()))


# ── Live SQLite execution ─────────────────────────────────────────────────────
#
# CROSS-T08: the SQLite ``VersionRepository`` reads run against a REAL
# migrated database here, not a fake connection. The fixture seeds the shape
# the contract names: two authorized snapshots on ``main``, one private
# snapshot on a ``feature`` branch, a vault-namespace snapshot, a snapshot
# that was private before a public flip, and an ACL grant for a third party.
#
# Every assertion below fails on the pre-fix SQLite repository:
#   * a namespace-None non-root caller was handed every snapshot (the
#     namespace pin was appended inside the builder for a non-None namespace
#     only, but the None check happened after two parameters were already
#     recorded, so the fail-closed branch was unreachable on the list path);
#   * ``exclude_namespaces`` was never subtracted, so the vault snapshot was
#     returned to a non-root caller and only masked on the way out;
#   * the ACL escape hatch was rendered but every bind was misaligned by the
#     duplicated namespace pin, so a grant never widened the read.

import asyncio
from collections.abc import Iterator
from types import SimpleNamespace

from mnemos.persistence.sqlite import SqliteBackend as _SqliteBackend
from mnemos.persistence.visibility import (
    DEFAULT_EXCLUDED_NAMESPACES as _DEFAULT_EXCLUDED_NAMESPACES,
)

_LIVE_OWNER = "alice"
_LIVE_OTHER = "bob"
_LIVE_STRANGER = "carol"
_LIVE_NS = "acme-ns"
_LIVE_MEMORY = "mem-live-1"


def _live_readable(user_id: str, *, groups: tuple[str, ...] = (), namespace: str = _LIVE_NS):
    return VisibilityFilter(
        scope=VisibilityScope.READABLE,
        user_id=user_id,
        group_ids=groups,
        namespace=namespace,
        exclude_namespaces=_DEFAULT_EXCLUDED_NAMESPACES,
    )


def _live_root():
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
        exclude_namespaces=_DEFAULT_EXCLUDED_NAMESPACES,
    )


@pytest.fixture()
def live_sqlite(tmp_path) -> Iterator[_SqliteBackend]:
    backend = _SqliteBackend(
        tmp_path / "history-contract.db",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
    )
    asyncio.run(backend.open())

    async def _seed() -> None:
        async with backend.transactional() as tx:
            conn = backend.memory_versions._conn(tx)
            await conn.execute(
                "INSERT INTO memories (id, content, owner_id, namespace, permission_mode) "
                "VALUES (?, ?, ?, ?, ?)",
                (_LIVE_MEMORY, "content v2", _LIVE_OWNER, _LIVE_NS, 644),
            )
            rows = [
                # (id, version_num, content, owner, namespace, mode, branch)
                ("live-v1", 1, "content v1", _LIVE_OWNER, _LIVE_NS, 600, "main"),
                ("live-v2", 2, "content v2", _LIVE_OWNER, _LIVE_NS, 644, "main"),
                ("live-f1", 1, "private work", _LIVE_OWNER, _LIVE_NS, 600, "feature-branch"),
                ("live-ve", 3, "vaulted secret", _LIVE_OWNER, "vault", 644, "main"),
            ]
            for vid, num, content, owner, ns, mode, branch in rows:
                await conn.execute(
                    "INSERT INTO memory_versions "
                    "(id, memory_id, version_num, content, owner_id, namespace, "
                    " permission_mode, branch) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (vid, _LIVE_MEMORY, num, content, owner, ns, mode, branch),
                )
            # ACL grant on the PARENT memory: bob has read on it even though
            # he is neither the owner nor a group member.
            await conn.execute(
                "INSERT INTO memory_acl (memory_id, principal, perm) VALUES (?, ?, 4)",
                (_LIVE_MEMORY, f"user:{_LIVE_OTHER}"),
            )
            await conn.commit()

    asyncio.run(_seed())
    try:
        yield backend
    finally:
        asyncio.run(backend.close())


def _live_list(backend, branch: str, visibility) -> list[int]:
    async def _run() -> list[int]:
        async with backend.transactional() as tx:
            rows = await backend.memory_versions.list_memory_versions(
                tx, _LIVE_MEMORY, branch, visibility
            )
            return [r["version_num"] for r in rows]

    return asyncio.run(_run())


def _live_get(backend, version_num: int, branch: str, visibility):
    async def _run():
        async with backend.transactional() as tx:
            return await backend.memory_versions.get_memory_version(
                tx, _LIVE_MEMORY, version_num, branch, visibility
            )

    return asyncio.run(_run())


def _live_contents(backend, nums, branch: str, visibility) -> list[tuple[int, str]]:
    async def _run():
        async with backend.transactional() as tx:
            rows = await backend.memory_versions.fetch_version_contents(
                tx, _LIVE_MEMORY, nums, branch, visibility
            )
            return [(r["version_num"], r["content"]) for r in rows]

    return asyncio.run(_run())


#: Snapshot rows the main-branch history reads may return: the two
#: authorized ``main`` snapshots. The vault snapshot is deliberately absent
#: from EVERY expectation here (see ``test_live_sqlite_vault_snapshot_*``).
_MAIN_SNAPSHOTS = [1, 2]


def test_live_sqlite_list_is_ordered_and_authorized(live_sqlite) -> None:
    """Owner, ACL grantee and root all get main's snapshots, oldest first.

    None of them sees the vault-namespace snapshot: the root bypass still
    applies the ``exclude_namespaces`` subtraction, so version history
    never returns a credential row.
    """
    assert _live_list(live_sqlite, "main", _live_readable(_LIVE_OWNER)) == _MAIN_SNAPSHOTS
    assert _live_list(live_sqlite, "main", _live_readable(_LIVE_OTHER)) == _MAIN_SNAPSHOTS
    assert _live_list(live_sqlite, "main", _live_root()) == _MAIN_SNAPSHOTS


def test_live_sqlite_private_branch_is_separate(live_sqlite) -> None:
    """The private branch's snapshot never appears in a main read."""
    assert _live_list(live_sqlite, "feature-branch", _live_readable(_LIVE_OWNER)) == [1]
    assert _live_list(live_sqlite, "main", _live_readable(_LIVE_OWNER)) == _MAIN_SNAPSHOTS


def test_live_sqlite_private_snapshot_hidden_after_public_flip(live_sqlite) -> None:
    """v1 was private at snapshot time; the v2 public flip must not expose it."""
    assert _live_list(live_sqlite, "main", _live_readable(_LIVE_STRANGER)) == [2]
    assert _live_get(live_sqlite, 1, "main", _live_readable(_LIVE_STRANGER)) is None
    v2 = _live_get(live_sqlite, 2, "main", _live_readable(_LIVE_STRANGER))
    assert v2 is not None and v2["version_num"] == 2
    v1 = _live_get(live_sqlite, 1, "main", _live_readable(_LIVE_OWNER))
    assert v1 is not None and v1["version_num"] == 1


def test_live_sqlite_foreign_namespace_does_not_leak(live_sqlite) -> None:
    """A caller pinned to another namespace sees nothing."""
    assert _live_list(live_sqlite, "main", _live_readable(_LIVE_OWNER, namespace="other-ns")) == []
    assert _live_get(live_sqlite, 1, "main", _live_readable(_LIVE_OWNER, namespace="other-ns")) is None
    assert (
        _live_contents(
            live_sqlite, [1, 2], "main", _live_readable(_LIVE_OWNER, namespace="other-ns")
        )
        == []
    )


def test_live_sqlite_namespace_none_fails_closed(live_sqlite) -> None:
    """A non-root principal without a namespace never widens to every tenant."""
    none_vis = VisibilityFilter(
        scope=VisibilityScope.READABLE,
        user_id=_LIVE_OWNER,
        group_ids=(),
        namespace=None,
        exclude_namespaces=_DEFAULT_EXCLUDED_NAMESPACES,
    )
    assert _live_list(live_sqlite, "main", none_vis) == []
    assert _live_get(live_sqlite, 1, "main", none_vis) is None
    assert _live_contents(live_sqlite, [1, 2], "main", none_vis) == []


def test_live_sqlite_vault_snapshot_never_surfaces(live_sqlite) -> None:
    """A vault-namespace snapshot is absent from list/get/diff for non-root."""
    vis = _live_readable(_LIVE_OWNER)
    assert 3 not in _live_list(live_sqlite, "main", vis)
    assert _live_get(live_sqlite, 3, "main", vis) is None
    assert [n for n, _ in _live_contents(live_sqlite, [1, 2, 3], "main", vis)] == _MAIN_SNAPSHOTS


def test_live_sqlite_root_history_subtracts_the_vault(live_sqlite) -> None:
    """The root bypass still subtracts the vault unless it is pinned.

    The history routes never unlock a vault snapshot: the explicit
    credential fetch is ``GET /v1/memories/{id}``, so ``ROOT_BYPASS`` with
    no namespace pin drops the vault-namespace snapshot. Pinning the vault
    namespace (the root-only opt-in) is the one way it becomes visible.
    """
    assert 3 not in _live_list(live_sqlite, "main", _live_root())
    assert _live_get(live_sqlite, 3, "main", _live_root()) is None
    pinned = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace="vault",
    )
    assert _live_get(live_sqlite, 3, "main", pinned) is not None


def test_live_sqlite_diff_omits_unreadable_sides(live_sqlite) -> None:
    """The diff read omits a snapshot the caller could not open directly."""
    assert _live_contents(live_sqlite, [1, 2], "main", _live_readable(_LIVE_OWNER)) == [
        (1, "content v1"),
        (2, "content v2"),
    ]
    assert [
        n for n, _ in _live_contents(live_sqlite, [1, 2], "main", _live_readable(_LIVE_STRANGER))
    ] == [2]


def test_live_sqlite_acl_grant_expands_the_read(live_sqlite) -> None:
    """The ACL escape hatch joins on the parent memory and binds in order."""
    granted = _live_readable(_LIVE_OTHER)
    ungranted = _live_readable(_LIVE_STRANGER)
    assert _live_get(live_sqlite, 1, "main", granted) is not None
    assert _live_get(live_sqlite, 1, "main", ungranted) is None
    assert _live_list(live_sqlite, "main", granted) == _MAIN_SNAPSHOTS
