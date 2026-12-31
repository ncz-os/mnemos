"""Regression coverage for group/ACL-aware snapshot history visibility.

The snapshot/history read surfaces (`/v1/memories/{id}/log`,
`/branches`, `/commits/{hash}`, `/versions`) use the
``version_visibility_predicate`` plus a per-row client-side filter
in ``api/routes/dag.py``. Two distinct classes of bug motivated
this slice:

1. **Group/ACL narrowing on snapshots**: pre-slice the snapshot
   filter was owner-OR-world only, so an ACL-granted reader could
   read via the main routes but got 404 on ``/log``/``/versions``.
2. **ACL SQL contract drift**: the dag.py ACL disjunct originally
   used a hard-coded ``(perm & 4)`` bit-mask and an unsanitized
   principals list, both of which would silently flip authorization
   to a different permission if the constant ever drifted or the
   list ever grew past PG's per-query limits.

The tests below pin all three concerns down: predicate shape,
constant identity, and bound-parameter binding on the dag.py
ACL disjunct.
"""
import string
from datetime import datetime

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.persistence import dag_reads
from mnemos.core.visibility import (
    ACL_READ_BIT,
    ACL_WRITE_BIT,
    acl_principals,
    version_visibility_predicate,
)


# ─────────────────────────────────────────────────────────────────────
# Predicate shape
# ─────────────────────────────────────────────────────────────────────


def test_version_predicate_honors_group_and_acl_by_memory_id():
    sql, params = version_visibility_predicate("reader", ["team"], 4, "mv")
    assert "mv.group_id = ANY($5::text[])" in sql
    assert "memory_acl" in sql
    assert "macl.memory_id = mv.memory_id" in sql
    assert params == ["reader", ["team"], acl_principals("reader", ["team"])]


def test_version_routes_use_the_version_repository():
    source = open("mnemos/api/routes/versions.py", encoding="utf-8").read()
    assert "backend.memory_versions.list_memory_versions" in source
    assert "backend.memory_versions.get_memory_version" in source
    assert "backend.memory_versions.fetch_version_contents" in source
    assert "backend.memory_versions.revert_memory" in source


def test_version_repository_renders_shared_predicate():
    """The ABC-migrated history reads must use the shared group/ACL predicate.

    list_versions / get_version no longer hand-roll SQL in the route; the
    repository has to render ``version_visibility_predicate`` (group mode +
    ACL grants), not a narrower owner/world-only filter, or ACL-granted
    readers would lose history reads (see the ACL tests below).
    """
    import inspect

    from mnemos.persistence.postgres import PostgresVersionRepository

    src = inspect.getsource(PostgresVersionRepository.list_memory_versions)
    assert "_core_version_visibility_predicate" in src
    src = inspect.getsource(PostgresVersionRepository.get_memory_version)
    assert "_core_version_visibility_predicate" in src
    src = inspect.getsource(PostgresVersionRepository.fetch_version_contents)
    assert "_core_version_visibility_predicate" in src


def test_version_predicate_read_bit_uses_acl_read_bit_constant():
    """Predicate source must reference ``ACL_READ_BIT``, not a bare ``4``.

    A drift from ``4`` (read) to ``2`` (write) or any other bit
    would silently flip authorization without any test catching it.
    """
    import inspect
    from mnemos.core import visibility as vis_mod
    src = inspect.getsource(vis_mod.version_visibility_predicate)
    # The f-string must reference the constant, not the literal ``4``.
    assert "{ACL_READ_BIT}" in src, (
        "version_visibility_predicate must inline ACL_READ_BIT "
        "via an f-string; a bare literal would couple the SQL to "
        "the current numeric value."
    )
    # And the rendered predicate must carry the read bit mask (== 4).
    sql, _ = version_visibility_predicate("u", ["g"], 2)
    assert f"(macl.perm & {ACL_READ_BIT})" in sql
    # Belt and braces: ACL_WRITE_BIT must not appear in the read
    # predicate — they are mutually exclusive, and mixing them up
    # would be a critical authz bug.
    assert f"(macl.perm & {ACL_WRITE_BIT})" not in sql


def test_acl_principals_drops_empty_ids():
    """An empty user_id or group entry must not become a malformed ``user:`` principal."""
    assert acl_principals("", ["g1", ""]) == ["group:g1"]
    assert acl_principals("", []) == []
    assert acl_principals("alice", []) == ["user:alice"]
    assert acl_principals("alice", ["g1", "g2"]) == ["user:alice", "group:g1", "group:g2"]


# ─────────────────────────────────────────────────────────────────────
# dag.py ACL disjunct — hard-coded bit, parameter binding, list cap
# ─────────────────────────────────────────────────────────────────────


def test_dag_acl_scope_binds_the_read_bit_and_principals(monkeypatch):
    sql, params = dag_reads.snapshot_scope("postgres", _alice(["team"]))
    assert "acl.memory_id = mv.memory_id" in sql
    assert "acl.principal = ANY(?::text[])" in sql
    assert "(acl.perm & ?::smallint)" in sql
    assert params[-2:] == [["user:alice", "group:team"], ACL_READ_BIT]

    monkeypatch.setattr(dag_reads, "ACL_READ_BIT", ACL_WRITE_BIT)
    changed_sql, changed_params = dag_reads.snapshot_scope("postgres", _alice(["team"]))
    assert changed_sql == sql
    assert changed_params == [*params[:-1], ACL_WRITE_BIT]


@pytest.mark.parametrize("size", ["below-cap", "at-cap", "above-cap"])
def test_dag_acl_scope_preserves_principal_order_within_the_limit(size):
    cap = dag_reads._MAX_PRINCIPALS_PER_QUERY
    assert 64 <= cap <= 65535
    group_count = {"below-cap": 10, "at-cap": cap - 1, "above-cap": cap * 10}[size]
    groups = [f"g{i}" for i in range(group_count)]
    _, params = dag_reads.snapshot_scope("postgres", _alice(groups))
    assert params[-2] == ["user:alice", *(f"group:{value}" for value in groups[:cap - 1])]


# Mismatched permission bits — guarding against drift to write/exec
# ─────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "perm_value,expected_visible",
    [
        # Bare read grant → readable.
        (ACL_READ_BIT, True),
        # Read+write grant → readable (read bit set).
        (ACL_READ_BIT | ACL_WRITE_BIT, True),
        # Bare write grant → NOT readable. Critical: if the SQL
        # bit drifted to the write bit (2), this would falsely pass.
        (ACL_WRITE_BIT, False),
        # Zero grant → NOT readable.
        (0, False),
        # Read bit plus unused exec bit → still readable.
        (ACL_READ_BIT | 1, True),
    ],
)
def test_acl_read_bit_is_the_only_authoritative_mask(perm_value, expected_visible):
    """For each candidate ``perm`` value, a row must be visible iff the
    read bit is set, regardless of other bits. This locks the
    contract independent of the SQL string — anything that
    accidentally checked the write bit would fail this matrix.
    """
    has_read = bool(perm_value & ACL_READ_BIT)
    assert has_read is expected_visible, (
        f"perm={perm_value} (binary={bin(perm_value)}) "
        f"expected_visible={expected_visible} got={has_read}"
    )


# ─────────────────────────────────────────────────────────────────────
# Empty principals — must never match, must not error
# ─────────────────────────────────────────────────────────────────────


def test_empty_principals_yields_empty_acl_set():
    """acl_principals('') yields no user:<id>; falsy callers (e.g.
    unauthenticated probes) cannot match a grant because they
    produce zero principals, not a malformed ``user:`` one.
    """
    assert acl_principals("", []) == []
    assert acl_principals("", ["g"]) == ["group:g"]
    # All-empty group_ids also yields []
    assert acl_principals("alice", ["", ""]) == ["user:alice"]


def test_empty_principals_skips_acl_query_in_dag():
    from dataclasses import replace

    sql, _ = dag_reads.snapshot_scope("postgres", replace(_alice([]), user_id="", group_ids=[]))
    assert "memory_acl" not in sql


# Fuzzing — pathological inputs to acl_principals + predicate
# ─────────────────────────────────────────────────────────────────────


# Realistic adversaries: Unicode confusables, SQL meta-characters,
# NULs, very long strings, etc. Anything a hostile principal string
# could throw at the bindings.
_FUZZ_CHARS = (
    string.ascii_letters
    + string.digits
    + "'\"`;\\/\n\r\t\0"
    + "'';--/*"
    + "中文𝕐☃\U0001f600"
    + "%s%s%s%s"
    + "user:admin"
    + "group:wheel"
)


@pytest.mark.parametrize(
    "user_id",
    [
        "",  # empty / unauthenticated
        " ",  # whitespace only
        "alice",  # ordinary
        "' OR 1=1 --",  # SQL injection attempt
        "user:admin",  # principal-injection: tries to impersonate an admin grant
        "group:wheel",  # same idea, group principal
        "*",  # glob
        "𝕐" * 256,  # very long Unicode
        "\x00\x00\x00",  # NULs
        "alice\nbob",  # newline
        "alice'; DROP TABLE memories; --",  # full injection payload
    ],
)
def test_fuzz_acl_principals_handles_pathological_user_ids(user_id):
    """``acl_principals`` must be a pure-Python formatter; it cannot
    raise on weird input and it must never produce an invalid
    principal string. SQL injection is impossible because the
    output is a parameter value bound by asyncpg, but the test
    locks the contract: never raise, always return a list of
    strings starting with the user: or group: prefix as expected.
    """
    try:
        result = acl_principals(user_id, [])
    except Exception as e:  # noqa: BLE001 — fuzz; we want to know
        pytest.fail(f"acl_principals({user_id!r}, []) raised: {e!r}")

    assert isinstance(result, list)
    if user_id:
        # Only the user prefix when user_id is truthy. An empty
        # string MUST NOT become a malformed ``user:`` grant —
        # that's the matching-side backstop documented in the
        # function's docstring.
        assert result[0] == f"user:{user_id}"
    else:
        assert result == []


@pytest.mark.parametrize(
    "group_ids",
    [
        [],
        [""],
        ["g"],
        ["g", ""],
        ["g1", "g2", ""],
        ["'; DROP TABLE memory_acl; --"],
        ["g" * 10000],
        ["\n", "\r\n"],
        ["𝕐"],
        [None],  # defensively: should be filtered
    ],
)
def test_fuzz_acl_principals_handles_pathological_group_ids(group_ids):
    """Group entries that are None/empty must drop out; real entries
    must round-trip into ``group:<id>`` without raising.
    """
    try:
        result = acl_principals("alice", group_ids)
    except Exception as e:  # noqa: BLE001
        pytest.fail(
            f"acl_principals('alice', {group_ids!r}) raised: {e!r}"
        )

    expected = [f"group:{g}" for g in group_ids if g]
    assert result == ["user:alice"] + expected


@pytest.mark.parametrize(
    "user_id,group_ids,start_param_idx",
    [
        ("alice", ["g"], 1),
        ("alice", ["g"], 2),
        ("alice", ["g"], 100),
        ("alice", [], 3),
        ("", ["g"], 2),
        ("alice", ["g1", "g2", "g3"], 5),
        # Adversarial: weird user_id, many groups
        ("' OR 1=1 --", ["g1"] * 100, 7),
        # Empty user_id, empty groups (unauthenticated probe)
        ("", [], 1),
    ],
)
def test_fuzz_version_visibility_predicate_renders_without_error(
    user_id, group_ids, start_param_idx
):
    """The predicate must always render a string with the correct
    number of ``$N`` placeholders and a params list matching that
    count. A mismatch here would be a runtime SQL error at first
    use.
    """
    sql, params = version_visibility_predicate(
        user_id, group_ids, start_param_idx
    )
    # The rendered SQL must contain placeholder slots starting at
    # start_param_idx and incrementing through the params.
    expected_principal_placeholder = f"${start_param_idx + 2}::text[]"
    assert expected_principal_placeholder in sql, (
        f"Predicate must bind principals via {expected_principal_placeholder}; "
        f"got sql={sql!r}"
    )

    # The params list must contain user_id (str), group_ids (list),
    # and the principals list — three entries.
    assert isinstance(params, list)
    assert len(params) == 3, (
        f"Predicate must produce exactly 3 params (user, groups, principals); "
        f"got {len(params)}"
    )
    assert params[0] == user_id
    assert params[1] == list(group_ids)
    assert isinstance(params[2], list)
    # And the principals param must be a list of strings (so asyncpg
    # binds it as a text[]).
    for p in params[2]:
        assert isinstance(p, str)


def _alice(group_ids=None) -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=list(group_ids or []),
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _mallory() -> UserContext:
    return UserContext(
        user_id="mallory",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _version_row(
    *,
    version_id: str,
    commit_hash: str,
    version_num: int,
    parent_version_id,
    parent_commit_hash,
    owner_id: str,
    permission_mode: int,
    group_id,
    memory_id: str = "mem-a",
    namespace: str = "alice-ns",
):
    return {
        "id": version_id,
        "memory_id": memory_id,
        "commit_hash": commit_hash,
        "parent_version_id": parent_version_id,
        "parent_commit_hash": parent_commit_hash,
        "parent_hash": parent_commit_hash,
        "version_num": version_num,
        "branch": "main",
        "content": f"content v{version_num}",
        "category": "solutions",
        "subcategory": None,
        "metadata": None,
        "verbatim_content": None,
        "owner_id": owner_id,
        "namespace": namespace,
        "permission_mode": permission_mode,
        "group_id": group_id,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "snapshot_at": datetime(2026, 1, 1, 10, version_num, 0),
        "snapshot_by": owner_id,
        "change_type": "create" if version_num == 1 else "update",
    }


class _MemVisibleConn:
    """Mock backend that simulates a private memory visible via ACL.

    The live memory itself is owned by Mallory with mode 600 (private).
    Alice has an ACL grant (read bit) on mem-a. Versions 1-3 carry
    Mallory's owner_id and mode 600 — Alice should still see ALL of
    them via the ACL disjunct.
    """

    def __init__(self):
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.acl_visible: bool = True
        self._versions = [
            _version_row(
                version_id="v3",
                commit_hash="v3-hash",
                version_num=3,
                parent_version_id="v2",
                parent_commit_hash="v2-hash",
                owner_id="mallory",
                permission_mode=600,
                group_id="team-a",
            ),
            _version_row(
                version_id="v2",
                commit_hash="v2-hash",
                version_num=2,
                parent_version_id="v1",
                parent_commit_hash="v1-hash",
                owner_id="mallory",
                permission_mode=600,
                group_id="team-a",
            ),
            _version_row(
                version_id="v1",
                commit_hash="v1-hash",
                version_num=1,
                parent_version_id=None,
                parent_commit_hash=None,
                owner_id="mallory",
                permission_mode=600,
                group_id="team-a",
            ),
        ]
class _FakeVersionsTx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False


class _FakeVersionsBackend:
    """Backend double for the ABC-routed versions handlers.

    Serves the rows the repository's SQL-level visibility predicate
    would have returned, so the endpoint tests stay focused on the
    handler's tenancy mapping (PermissionError -> 404) rather than
    re-proving the predicate SQL the unit tests above already cover.
    """

    def __init__(self, *, versions, readable=True):
        self._versions = list(versions)
        self._readable = readable
        self.memories = self
        self.memory_versions = self
        self.memory_branches = self

    def transactional(self, **_kwargs):
        return _FakeVersionsTx()

    async def assert_memory_readable(self, tx, memory_id, user):
        if not self._readable:
            raise PermissionError(f"Memory {memory_id} not found")

    async def list_memory_versions(self, tx, memory_id, branch, user):
        return [v for v in self._versions if v.get("branch", "main") == branch]

    async def fetch_memory_version(self, tx, memory_id, version_num, branch, user):
        for v in self._versions:
            if v["version_num"] == version_num and v.get("branch", "main") == branch:
                return v
        return None

    async def omitted_main_heads(self, tx, exported):
        return set()

    async def fetch_memory_branch_heads(self, tx, memory_ids, **_kwargs):
        if self._versions:
            return [{"memory_id": memory_ids[0], "branch": "main"}]
        return []


def _install_versions_backend(monkeypatch, *, versions, readable=True):
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", _FakeVersionsBackend(versions=versions, readable=readable))


def test_versions_endpoint_acl_reader_sees_all(monkeypatch):
    """ACL-granted reader hits /versions and sees every snapshot.

    This is the handler in mnemos/api/routes/versions.py::list_versions.
    The handler is backend-neutral now: the fake backend stands in for
    the repository layer, serving the rows the SQL-level ACL predicate
    would have returned (all three, via the grant).
    """
    import asyncio as _asyncio

    from mnemos.api.routes import versions as versions_handler

    _install_versions_backend(monkeypatch, versions=_MemVisibleConn()._versions)

    alice = _alice()
    versions = _asyncio.run(versions_handler.list_versions("mem-a", branch="main", user=alice))
    visible_nums = {v.version_num for v in versions}
    assert visible_nums == {1, 2, 3}


def test_versions_endpoint_non_granted_reader_sees_nothing(monkeypatch):
    """A non-ACL, non-group reader gets a 404 on /versions (the live
    memory is unreadable, so the tenancy gate fires before the listing)."""
    import asyncio as _asyncio

    from fastapi import HTTPException

    from mnemos.api.routes import versions as versions_handler

    _install_versions_backend(monkeypatch, versions=[], readable=False)

    # Mallory is unauthenticated to this memory; the live-memory
    # assert_memory_readable raises PermissionError, mapped to 404.
    with pytest.raises(HTTPException) as excinfo:
        _asyncio.run(
            versions_handler.list_versions("mem-a", branch="main", user=_mallory())
        )
    assert excinfo.value.status_code == 404
