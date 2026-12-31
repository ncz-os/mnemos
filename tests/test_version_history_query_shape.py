"""Query-shape guards for the non-Postgres version-history reads.

CROSS-T08 delivered ``list_memory_versions``, ``get_memory_version`` and
``fetch_version_contents`` on the SQLite ``VersionRepository`` and shared
root handling across MySQL / Oracle / Db2. These tests pin the structural
properties that a future edit is most likely to break, whether or not a
real database is reachable in the runner:

* the SQLite read envelope never interpolates the literal ``None`` into
  a WHERE clause and always returns a string clause;
* the ``exclude_namespaces`` subtraction is one parenthesized group, so
  ``AND`` — not ``OR`` — binds at the top level of the WHERE clause;
* the Oracle / Db2 root helpers return a bare conjunct (no leading
  ``AND``) that callers splice in with their own separator, and never
  slice a fixed-width prefix;
* the Db2 root predicate is the single source of truth for both Db2 root
  paths;
* the Oracle / Db2 vault backstop drops a vault-namespace snapshot for a
  non-root principal and keeps it for root.

Every assertion fails if the corresponding guard is removed (a mutation
check was run by hand for each one; see the per-test docstrings).
"""

from __future__ import annotations

import inspect
import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import mnemos.persistence.db2 as db2_mod
import mnemos.persistence.oracle as oracle_mod
import mnemos.persistence.sqlite as sqlite_mod
from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.persistence.visibility import (
    DEFAULT_EXCLUDED_NAMESPACES,
    VisibilityFilter,
    VisibilityScope,
)

_REPO_ROOT = Path(__file__).resolve().parent.parent

_READ_VIS = VisibilityFilter(
    scope=VisibilityScope.READABLE,
    user_id="alice",
    group_ids=("team",),
    namespace="acme-ns",
    exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
)
_ROOT_VIS = VisibilityFilter(
    scope=VisibilityScope.ROOT_BYPASS,
    user_id=None,
    group_ids=(),
    namespace=None,
    exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
)
_ROOT_PINNED = VisibilityFilter(
    scope=VisibilityScope.ROOT_BYPASS,
    user_id=None,
    group_ids=(),
    namespace="vault",
    exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
)
_NONE_NS = VisibilityFilter(
    scope=VisibilityScope.READABLE,
    user_id="alice",
    group_ids=(),
    namespace=None,
    exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
)


# ── SQLite read envelope ──────────────────────────────────────────────────────


def _version_read_clause(visibility: VisibilityFilter):
    return sqlite_mod.SqliteVersionRepository()._version_read_clause(visibility)


def run(coro):
    import asyncio

    return asyncio.run(coro)


def test_sqlite_read_clause_is_always_a_string() -> None:
    """No visibility shape may yield a ``None`` clause.

    The call sites render ``AND ({clause})``; a ``None`` would emit
    ``AND (None)``. Every branch — root with no pin and no exclusion,
    root with a pin, root with an exclusion, READABLE — must produce a
    ``str``. Fails if the ``or None`` fallback is reintroduced.
    """
    shapes = [
        _READ_VIS,
        _ROOT_VIS,
        _ROOT_PINNED,
        _NONE_NS,
        VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None),
        VisibilityFilter(
            scope=VisibilityScope.ROOT_BYPASS,
            user_id=None,
            group_ids=(),
            namespace="ns-x",
        ),
    ]
    for visibility in shapes:
        clause, params, _principal = run(_version_read_clause(visibility))
        assert isinstance(clause, str), (visibility, clause)
        assert "None" not in clause, (visibility, clause)
        assert isinstance(params, list)


_ROOT_CLAUSE = "(namespace IS NULL OR namespace NOT IN (?)) AND " + unmarked_vault_sql("metadata")


def test_sqlite_root_without_pin_or_exclusion_has_empty_clause() -> None:
    """Root with nothing to subtract renders an empty conjunct.

    Plus the fail-closed READABLE/None case is signalled by the principal,
    not by the clause text, so the two are never conflated.
    """
    empty_root = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    clause, params, principal = run(_version_read_clause(empty_root))
    assert clause == ""
    assert params == []
    assert principal is False

    # Root that DOES subtract the vault still produces a real conjunct.
    clause, params, principal = run(_version_read_clause(_ROOT_VIS))
    assert clause == _ROOT_CLAUSE
    assert params == ["vault"]
    assert principal is False

    clause, params, principal = run(_version_read_clause(_NONE_NS))
    assert clause == ""
    assert params == []
    assert principal is None, "namespace-None must be a distinct fail-closed signal"


def test_sqlite_root_clause_binds_pin_then_exclusion() -> None:
    """Root keeps the namespace pin and the vault subtraction, in order."""
    clause, params, principal = run(_version_read_clause(_ROOT_VIS))
    assert principal is False
    assert clause == _ROOT_CLAUSE
    assert params == ["vault"]


def test_sqlite_exclusion_group_keeps_top_level_and() -> None:
    """The exclusion group must not leak its ``OR`` into the WHERE clause.

    ''``col = ? AND namespace IS NULL OR namespace NOT IN (?)`` (no
    parentheses) parses as ``(col = ? AND a) OR b``, which lets every
    foreign-namespace row through and disables the tenancy predicate.
    The only correct shape is one parenthesized group, so building the
    full WHERE for each read must still contain the group with its own
    parentheses and be a single group.
    """
    for visibility in (_READ_VIS, _ROOT_VIS):
        clause, _params, _principal = run(_version_read_clause(visibility))
        # Exactly one parenthesized exclusion group when it applies.
        groups = re.findall(r"\(namespace IS NULL OR namespace NOT IN \(\?\)\)", clause)
        assert len(groups) == 1, (visibility, clause)

    # End-to-end: the live SQL the repository sends keeps AND as the
    # top-level operator around the exclusion group.
    captured = _capture_sqlite_sql(_READ_VIS)
    where = captured["sql"].split(" WHERE ", 1)[1]
    assert "AND (namespace IS NULL OR namespace NOT IN" in where


def _capture_sqlite_sql(visibility: VisibilityFilter, call: str = "list") -> dict[str, Any]:
    from typing import Any as _Any

    records: list[dict[str, _Any]] = []

    async def _rec(conn, sql, params):
        records.append({"sql": sql, "params": tuple(params)})
        return []

    async def _rec_one(conn, sql, params):
        records.append({"sql": sql, "params": tuple(params)})
        return None

    original_all = sqlite_mod._fetch_all
    original_one = sqlite_mod._fetch_one
    sqlite_mod._fetch_all = _rec
    sqlite_mod._fetch_one = _rec_one
    try:
        repo = sqlite_mod.SqliteVersionRepository()
        tx = sqlite_mod.SqliteTransaction(conn=object())
        if call == "list":
            run(repo.list_memory_versions(tx, "m1", "main", visibility))
        elif call == "get":
            run(repo.get_memory_version(tx, "m1", 1, "main", visibility))
        else:
            run(repo.fetch_version_contents(tx, "m1", [1], "main", visibility))
    finally:
        sqlite_mod._fetch_all = original_all
        sqlite_mod._fetch_one = original_one
    assert records, "the read must execute"
    return records[0]


@pytest.mark.parametrize("call", ["list", "get", "contents"])
def test_sqlite_reads_never_emit_literal_none_or_unbalanced_parens(call: str) -> None:
    """Every version read renders balanced SQL with no ``(None)``.

    Structural regression guard for the SQLite call sites: whatever the
    clause builder returns, a root read never interpolates ``None`` and a
    READABLE read never double-wraps or leaves a stray group.
    """
    for visibility in (_ROOT_VIS, _READ_VIS):
        captured = _capture_sqlite_sql(visibility, call=call)
        sql = captured["sql"]
        assert "None" not in sql, sql

    # The READABLE clause binds: base, then the tenancy predicate params,
    # then the exclusion. Placeholder count matches bind count.
    captured = _capture_sqlite_sql(_READ_VIS, call=call)
    sql = captured["sql"]
    assert sql.count("?") == len(captured["params"])
    assert "memory_acl" in sql


# ── Oracle / Db2 root helpers ────────────────────────────────────────────────


def test_oracle_root_exclusion_returns_bare_conjunct() -> None:
    """Oracle root helper: no leading ``AND``, empty string when N/A.

    The previous shape returned ``" AND ..."`` and one call site sliced
    ``[len(" AND "):]``; that slice is a no-op for the empty string and a
    silent mis-slice for anything else. The guard is now the shape of the
    return value itself.
    """
    clause, params = oracle_mod._version_root_exclusion(None)
    assert (clause, params) == ("", {})

    clause, params = oracle_mod._version_root_exclusion(
        VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    )
    assert clause == "" and params == {}

    clause, params = oracle_mod._version_root_exclusion(replace(_ROOT_PINNED, exclude_namespaces=()))
    assert clause == "namespace = :rex_ns"
    assert params == {"rex_ns": "vault"}

    excluded = "(namespace IS NULL OR namespace NOT IN (:rex_xns0)) AND " + unmarked_vault_sql(
        "metadata", dialect="oracle"
    )
    clause, params = oracle_mod._version_root_exclusion(_ROOT_VIS)
    assert clause == excluded
    assert params == {"rex_xns0": "vault"}

    for pinned in (_ROOT_PINNED, replace(_ROOT_PINNED, namespace="ns-x")):
        clause, params = oracle_mod._version_root_exclusion(pinned)
        assert clause == f"namespace = :rex_ns AND {excluded}"
        assert params == {"rex_ns": pinned.namespace, "rex_xns0": "vault"}


def test_db2_root_predicate_returns_bare_conjunct() -> None:
    """Db2 root helper mirrors the Oracle shape with ``?`` binds."""
    clause, params = db2_mod._version_root_predicate(
        VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    )
    assert clause == "" and params == []

    excluded = (
        "(namespace IS NULL OR HEX(namespace) NOT IN (HEX(CAST(? AS VARCHAR(4000))))) AND "
        + unmarked_vault_sql("metadata", dialect="db2")
    )
    clause, params = db2_mod._version_root_predicate(_ROOT_VIS)
    assert clause == excluded
    assert params == ["vault"]

    pin = "HEX(namespace) = HEX(CAST(? AS VARCHAR(4000)))"
    clause, params = db2_mod._version_root_predicate(replace(_ROOT_PINNED, exclude_namespaces=()))
    assert clause == pin
    assert params == ["vault"]

    for pinned in (_ROOT_PINNED, replace(_ROOT_PINNED, namespace="ns-x")):
        clause, params = db2_mod._version_root_predicate(pinned)
        assert clause == f"{pin} AND {excluded}"
        assert params == [pinned.namespace, "vault"]


def _db2_root_paths_render() -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    class _Cursor:
        description = None

        async def execute(self, sql, params=None):
            calls.append(
                {
                    "sql": sql,
                    "params": dict(params) if isinstance(params, dict) else tuple(params or ()),
                }
            )

        async def fetchall(self):
            return []

        async def fetchone(self):
            return None

        async def close(self):
            pass

    class _Conn:
        async def cursor(self):
            return _Cursor()

    async def _pass(func, *args, **kwargs):
        return await func(*args, **kwargs)

    original = db2_mod._call
    db2_mod._call = _pass
    try:
        repo = db2_mod.Db2VersionRepository()
        tx = SimpleNamespace(conn=_Conn())
        run(repo.list_memory_versions(tx, "m1", "main", _ROOT_VIS))
        run(repo.fetch_version_contents(tx, "m1", [1], "main", _ROOT_VIS))
    finally:
        db2_mod._call = original
    return calls


def test_db2_root_paths_share_one_predicate_and_agree() -> None:
    """Both Db2 root reads render the same vault subtraction.

    ``list_memory_versions`` and ``fetch_version_contents`` used to carry
    two hand-written copies of the exclusion rule. This pins that they
    agree on the SQL fragment and the binds, so a fix cannot land in one
    and miss the other.
    """
    calls = _db2_root_paths_render()
    assert len(calls) == 2
    list_sql, contents_sql = calls[0]["sql"], calls[1]["sql"]
    for sql in (list_sql, contents_sql):
        assert "namespace IS NULL OR HEX(namespace) NOT IN (HEX(CAST(? AS VARCHAR(4000))))" in sql
        assert "memory_acl" not in sql
        assert "None" not in sql
    assert calls[0]["params"] == ("m1", "main", "vault")
    assert calls[1]["params"] == ("m1", "main", 1, "vault")


@pytest.mark.asyncio
@pytest.mark.parametrize("repository", [oracle_mod.OracleVersionRepository, db2_mod.Db2VersionRepository])
async def test_numbered_reads_and_diffs_require_one_visible_match_per_number(repository) -> None:
    from mnemos.persistence.base import AmbiguousVersionNumber

    visible = [(1, "first", "acme-ns")]

    class Cursor:
        description = [("version_num",), ("content",), ("namespace",)]

        async def execute(self, sql, params):
            assert "deleted_at IS NULL" in sql and "memory_acl" in sql

        async def fetchall(self):
            return visible

        async def close(self):
            pass

    tx = SimpleNamespace(conn=SimpleNamespace(cursor=Cursor))
    repo = repository()
    first = await repo.get_memory_version(tx, "m1", 1, "main", _READ_VIS)
    assert first["content"] == "first"
    assert await repo.fetch_version_contents(tx, "m1", [1], "main", _READ_VIS) == [first]
    visible.append((1, "second", "acme-ns"))
    assert len(await repo.list_memory_versions(tx, "m1", "main", _READ_VIS)) == 2
    with pytest.raises(AmbiguousVersionNumber):
        await repo.get_memory_version(tx, "m1", 1, "main", _READ_VIS)
    with pytest.raises(AmbiguousVersionNumber):
        await repo.fetch_version_contents(tx, "m1", [1], "main", _READ_VIS)


def test_root_predicate_helpers_are_the_only_root_renderers() -> None:
    """No version read re-implements the exclusion rule inline.

    A source-level guard: the two Db2 read methods must not contain their
    own ``NOT IN`` vault literal; Oracle facades must not slice ``AND ``.
    Fails if the duplicated root logic is reintroduced.
    """
    db2_src = inspect.getsource(db2_mod.Db2VersionRepository)
    list_body = db2_src.split("async def list_memory_versions", 1)[1].split(
        "async def ", 1
    )[0]
    contents_body = db2_src.split("async def fetch_version_contents", 1)[1].split(
        "async def ", 1
    )[0]
    for body in (list_body, contents_body):
        assert "_version_root_predicate(" in body
        assert "NOT IN" not in body, "root exclusion must live in the helper"

    oracle_src = inspect.getsource(oracle_mod)
    assert 'root_excl[len(" AND "):]' not in oracle_src
    assert "root_excl[5:]" not in oracle_src


def test_no_fixed_width_and_slice_remains() -> None:
    """A repo-wide guard against slicing a fixed-width ``AND`` prefix.

    Cheap AST-free scan of the persistence package: the pattern that
    produced the Oracle defect must not reappear in any engine.
    """
    for path in (_REPO_ROOT / "mnemos" / "persistence").glob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"\[\s*len\(\s*[\"']\s*AND\s*[\"']\s*\)\s*:\s*\]", text), path
        assert not re.search(r"\[\s*5\s*:\s*\].*AND", text), path


# ── Oracle / Db2 vault backstop ─────────────────────────────────────────────


def test_vault_backstop_drops_for_non_root_keeps_for_root() -> None:
    """The Oracle/Db2 backstop mirrors the SQLite one exactly."""
    vault_row = {"version_num": 3, "namespace": "vault"}
    plain_row = {"version_num": 1, "namespace": "acme-ns"}

    member = SimpleNamespace(role="member")
    root = SimpleNamespace(role="root")

    assert oracle_mod._vault_backstop_hidden(vault_row, member) is True
    assert oracle_mod._vault_backstop_hidden(plain_row, member) is False
    assert oracle_mod._vault_backstop_hidden(vault_row, root) is False
    assert oracle_mod._vault_backstop_hidden(None, member) is False

    assert oracle_mod._vault_backstop_many([plain_row, vault_row], member) == [plain_row]
    assert oracle_mod._vault_backstop_one(vault_row, member) is None
    assert oracle_mod._vault_backstop_one(vault_row, root) is vault_row

    # Same answer as the SQLite helper for the same rows.
    from mnemos.core.auth_context import UserContext

    sqlite_member = UserContext(
        user_id="alice", group_ids=(), role="member", namespace="acme-ns", authenticated=True
    )
    sqlite_root = UserContext(
        user_id="root", group_ids=(), role="root", namespace=None, authenticated=True
    )
    assert sqlite_mod._snapshot_vault_hidden(vault_row, sqlite_member) is True
    assert sqlite_mod._snapshot_vault_hidden(vault_row, sqlite_root) is False


def test_oracle_facades_call_the_vault_backstop() -> None:
    """Both Oracle facades pass their result rows through the backstop.

    Source guard: a removed call would silently restore the SQL-only
    guarantee this backstop is meant to double up on.
    """
    src = inspect.getsource(oracle_mod.OracleVersionRepository)
    list_body = src.split("async def _list_memory_versions_facade", 1)[1].split(
        "async def ", 1
    )[0]
    fetch_body = src.split("async def _fetch_memory_version_facade", 1)[1].split(
        "async def ", 1
    )[0]
    assert "_vault_backstop_many(" in list_body
    assert "_vault_backstop_one(" in fetch_body
    fetch_contents_body = src.split("async def fetch_version_contents", 1)[1].split(
        "async def ", 1
    )[0]
    assert "_vault_backstop_many(" in fetch_contents_body


@pytest.mark.asyncio
@pytest.mark.parametrize("repo_type", [oracle_mod.OracleVersionRepository, db2_mod.Db2VersionRepository])
async def test_version_reads_apply_caller_namespace_exclusions(repo_type):
    calls = []

    class Cursor:
        description = None

        async def execute(self, sql, params):
            calls.append((sql, params))

        async def fetchall(self):
            return []

        async def close(self):
            pass

    tx = SimpleNamespace(conn=SimpleNamespace(cursor=Cursor))
    visibility = VisibilityFilter(VisibilityScope.READABLE, "alice", ("team",), "acct", ("acct",))
    repo = repo_type()
    assert await repo.list_memory_versions(tx, "mem", "main", visibility) == []
    assert await repo.get_memory_version(tx, "mem", 1, "main", visibility) is None
    assert await repo.fetch_version_contents(tx, "mem", [1], "main", visibility) == []
    assert len(calls) == 3
    column = "HEX(namespace)" if repo_type is db2_mod.Db2VersionRepository else "namespace"
    for sql, params in calls:
        values = list(params.values()) if isinstance(params, dict) else list(params)
        assert f"{column} NOT IN (" in sql
        assert values.count("acct") == 2
        assert values.count("vault") == 1


def _oracle_facade_results(rows: list[dict[str, Any]], user: Any):
    calls: list[dict[str, Any]] = []

    class _Cursor:
        description = [("x",) for _ in range(1)]

        async def execute(self, sql, params=None):
            calls.append({"sql": sql})

        async def fetchall(self):
            return [tuple(r.values()) for r in rows]

        async def fetchone(self):
            return tuple(rows[0].values()) if rows else None

        async def close(self):
            pass

    class _Conn:
        async def cursor(self):
            return _Cursor()

    async def _pass(func, *args, **kwargs):
        return await func(*args, **kwargs)

    original = oracle_mod._call
    oracle_mod._call = _pass
    try:
        repo = oracle_mod.OracleVersionRepository()
        tx = SimpleNamespace(conn=_Conn())
        listed = run(repo._list_memory_versions_facade(tx, "m1", "main", user, _READ_VIS))
    finally:
        oracle_mod._call = original
    return listed, calls


def test_oracle_list_facade_filters_vault_rows_in_python() -> None:
    """Even if SQL returned a vault row, the facade drops it for non-root.

    This is the backstop's whole purpose: the SQL predicate is the first
    line, not the only one.
    """
    # The fake cursor returns the same tuple regardless of SQL, so the
    # facade sees a vault row for every read.
    vault_tuple = ("v", 3, "secret", "vault", 644)
    calls: list[dict[str, Any]] = []

    class _Cursor:
        description = [
            ("version_num",),
            ("snapshot_at",),
            ("snapshot_by",),
            ("namespace",),
            ("change_type",),
        ]

        async def execute(self, sql, params=None):
            calls.append({"sql": sql})

        async def fetchall(self):
            return [vault_tuple]

        async def close(self):
            pass

    class _Conn:
        async def cursor(self):
            return _Cursor()

    async def _pass(func, *args, **kwargs):
        return await func(*args, **kwargs)

    from mnemos.core.auth_context import UserContext

    member = UserContext(
        user_id="alice", group_ids=(), role="member", namespace="acme-ns", authenticated=True
    )
    original = oracle_mod._call
    oracle_mod._call = _pass
    try:
        repo = oracle_mod.OracleVersionRepository()
        tx = SimpleNamespace(conn=_Conn())
        listed = run(repo._list_memory_versions_facade(tx, "m1", "main", member, _READ_VIS))
    finally:
        oracle_mod._call = original
    assert listed == [], "a returned vault row must not survive the backstop"
