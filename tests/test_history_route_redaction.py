"""M2 (code-health decisions 2026-10-31): history routes honour redaction.

``get_memory`` has masked credential spans since the 2026-06-13
release block (``_should_redact_secrets`` + ``row_to_memory``), but the
*history* routes were never routed through the same gate:

* ``GET /v1/memories/{id}/versions/{n}`` — ``_row_to_version`` returned
  the raw snapshot content.
* ``GET /v1/memories/{id}/diff`` — diffed two raw snapshots.
* ``GET /v1/memories/{id}/log`` and ``GET /v1/memories/{id}/commits/{h}``
  — returned raw commit content.
* the MCP ``checkout_memory`` / ``diff_memory_commits`` tools — returned
  the rows from the same repositories.
* ``revert_memory``'s response — returned the live row unframed.
* ``PATCH /v1/memories/{id}`` — returned the live row unframed.

So a non-root caller who could GET a memory and see ``[REDACTED]`` could
walk the version log and read the same credential in plaintext. The vault
namespace exclusion still hides vaulted rows (they 404 / are filtered);
this is the incidental-span + vaulted-miss backstop applied to history.

Contract pinned here: every history read passes through
``_should_redact_secrets`` (+ ``_should_frame_data``); **no** route grants
a plaintext history read. ``include_secrets`` is root-only and, as on
``GET /v1/memories/{id}``, only ever unlocks a vault-namespace row.

The fixture secret (``hunter2`` in a password clause) is the classifier's
REDACT tier — an incidental span that does NOT move the row to the vault —
so the masking is observable through the ordinary visibility predicate.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

import mnemos.api.routes.memories as memories_route
from mnemos.api.dependencies import UserContext
from mnemos.api.routes import dag as dag_handler
from mnemos.api.routes import versions as versions_handler
from mnemos.domain.models import MemoryUpdateRequest
from mnemos.persistence.visibility import DEFAULT_EXCLUDED_NAMESPACES

SECRET = "hunter2"
SECRET_TEXT = "the guest wifi password is hunter2 for the lab network"
MASKED_TEXT = "the guest wifi password is [REDACTED] for the lab network"
VAULT_TEXT = "INFRASTRUCTURE CREDENTIALS: TYPHON root login password is DenylistSelfTest2NotReal99"


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="alice-ns",
        authenticated=True,
    )


def _version_row(**overrides) -> dict:
    row = {
        "id": "v1-id",
        "memory_id": "mem-1",
        "version_num": 1,
        "commit_hash": "c1",
        "content": SECRET_TEXT,
        "category": "solutions",
        "subcategory": None,
        "metadata": {"note": "v1"},
        "verbatim_content": SECRET_TEXT,
        "owner_id": "alice",
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "snapshot_at": datetime(2026, 1, 1, 12, 0, 0),
        "snapshot_by": "alice",
        "change_type": "create",
        "branch": "main",
    }
    row.update(overrides)
    return row


def _memory_row(**overrides) -> dict:
    row = {
        "id": "mem-1",
        "content": SECRET_TEXT,
        "category": "solutions",
        "subcategory": None,
        "created": datetime(2026, 1, 1, 12, 0, 0),
        "updated": datetime(2026, 1, 1, 12, 0, 0),
        "metadata": {"note": "v1"},
        "quality_rating": 80,
        "compressed_content": None,
        "verbatim_content": SECRET_TEXT,
        "owner_id": "alice",
        "group_id": None,
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
    }
    row.update(overrides)
    return row


def _dag_version(**overrides) -> dict:
    row = _version_row(
        id="v1",
        version_num=1,
        group_id=None,
        commit_hash="c1",
        parent_version_id=None,
        parent_commit_hash=None,
        depth=1,
    )
    row.update(overrides)
    return row


class _PoolCtx:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *_args):
        return False


def _install_pool(monkeypatch, conn):
    """Point the versions routes at a fake backend facade (NG2-MN-018).

    ``list_versions`` / ``get_version`` resolve the persistence backend
    and call ``VersionRepository`` inside ``backend.transactional()``.
    The fake backend serves the REAL Postgres repositories over the
    stub asyncpg connection, so the SQL under test is the shipped SQL —
    only the transport is fake.
    """
    import mnemos.core.lifecycle as lc
    from mnemos.persistence.postgres import (
        PostgresMemoryRepository,
        PostgresTransaction,
        PostgresVersionRepository,
    )

    tx = PostgresTransaction(conn, MagicMock())

    class _Ctx:
        async def __aenter__(self):
            return tx

        async def __aexit__(self, *_args):
            return False

    class _VersionsBackend:
        """Minimal facade exposing only what the ABC-routed history reads use.

        Deliberately NOT a MagicMock: ``require_postgres_pool_or_503``
        treats any backend with a truthy ``pool`` attribute as pool-backed,
        which would hijack the still-raw revert/dag routes. A plain
        object has no ``pool`` attribute, so those routes fall through to
        the installed ``_pool`` exactly as before.
        """

        def __init__(self):
            self.memories = PostgresMemoryRepository()
            self.memory_versions = PostgresVersionRepository()

        def transactional(self):
            return _Ctx()

    monkeypatch.setattr(lc, "_persistence_backend", _VersionsBackend())
    # revert / dag routes still acquire the raw pool (their slices
    # are pending); keep it installed so those tests exercise them.
    pool = MagicMock()
    pool.acquire = lambda: _PoolCtx(conn)
    monkeypatch.setattr(lc, "_pool", pool)


class _FakeVersionsTx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


class _FakeVersionsBackend:
    """Minimal backend double for the ABC-routed versions handlers.

    list_versions/get_version go through ``backend.transactional()`` +
    ``backend.memories.assert_memory_readable`` +
    ``backend.memory_versions.list/fetch`` — never the raw pool — so the
    double serves pre-filtered rows instead of SQL text.
    """

    def __init__(self, *, version_row=None, version_rows=None):
        self._version_row = version_row
        self._version_rows = (
            version_rows if version_rows is not None else ([version_row] if version_row is not None else [])
        )
        self.memories = self
        self.memory_versions = self
        self.memory_branches = self

    def transactional(self, **_kwargs):
        return _FakeVersionsTx()

    async def assert_memory_readable(self, tx, memory_id, user):
        return None

    async def list_memory_versions(self, tx, memory_id, branch, user):
        return list(self._version_rows)

    async def get_memory_version(self, tx, memory_id, version_num, branch, visibility):
        return self._version_row

    async def omitted_main_heads(self, tx, exported):
        return set()

    async def fetch_memory_branch_heads(self, tx, memory_ids, **_kwargs):
        if self._version_rows:
            return [{"memory_id": memory_ids[0], "branch": "main"}]
        return []


def _install_versions_backend(monkeypatch, *, version_row=None, version_rows=None):
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(
        lc,
        "_persistence_backend",
        _FakeVersionsBackend(version_row=version_row, version_rows=version_rows),
    )


# ── versions.py: get_version ────────────────────────────────────────────────


class _VersionConn:
    """Stub connection for the versions routes (no live Postgres)."""

    def __init__(self, *, version_row=None, diff_rows=None):
        self.version_row = version_row
        self.diff_rows = diff_rows or []
        self.fetchrow_calls: list[tuple[str, tuple]] = []

    async def fetchrow(self, sql: str, *args):
        self.fetchrow_calls.append((sql, args))
        compact = " ".join(sql.split())
        if compact.startswith("SELECT 1 FROM memories WHERE id = $1"):
            return {"ok": 1}
        if compact.startswith("SELECT 1 FROM memory_versions"):
            return {"ok": 1}
        if "FROM memory_versions WHERE memory_id = $1 AND version_num = $2" in compact:
            return self.version_row
        raise AssertionError(f"unexpected fetchrow SQL: {sql}")

    async def fetch(self, sql: str, *args):
        compact = " ".join(sql.split())
        if "SELECT version_num, snapshot_at, snapshot_by, change_type, content, branch" in compact:
            assert "verbatim_content" in compact
            return self.diff_rows
        if "SELECT version_num, content, metadata, namespace, verbatim_content FROM memory_versions" in compact:
            if "permission_mode % 10" in compact:
                # NG2-MN-018 diff slice: repository path carries the
                # per-snapshot visibility predicate + namespace pin, then
                # the ``exclude_namespaces`` subtraction binds. The
                # namespace is therefore not the trailing argument; the
                # double reads it by position (memory_id=$1, nums=$2,
                # branch=$3, vis..., ns, excl...).
                ns_pos = len(args) - 1 - len(DEFAULT_EXCLUDED_NAMESPACES)
                kept = []
                for r in self.diff_rows:
                    row = {"memory_id": "mem-1", "owner_id": "alice",
                           "namespace": "alice-ns", "permission_mode": 600,
                           **r}
                    namespace = args[ns_pos]
                    caller = args[3]
                    if row.get("namespace") != namespace:
                        continue
                    if row.get("owner_id") == caller:
                        kept.append(r)
                        continue
                    if (row.get("permission_mode") or 0) % 10 >= 4:
                        kept.append(r)
                return kept
            return self.diff_rows
        raise AssertionError(f"unexpected fetch SQL: {sql}")


def test_non_root_get_version_masks_secret_spans(monkeypatch):
    _install_versions_backend(monkeypatch, version_row=_version_row())

    version = asyncio.run(versions_handler.get_version("mem-1", 1, user=_alice()))

    assert SECRET not in version.content
    # Content may be wrapped in the untrusted-data frame; the masked body
    # must still be the only version of the text returned.
    assert MASKED_TEXT in version.content
    assert version.verbatim_content is not None
    assert SECRET not in version.verbatim_content


@pytest.mark.parametrize("same", [True, False])
def test_version_masks_shared_coordinates_only_for_identical_copies(monkeypatch, same):
    body = f"book chapter and {SECRET_TEXT}"
    alternate = body if same else "original transcript"
    metadata = {"secret_redact_spans": [[0, 4]]}
    if same:
        metadata["secret_redact_fields"] = {"verbatim_content": [[5, 12]]}
    snapshot = _version_row(content=body, verbatim_content=alternate, metadata=json.dumps(metadata))
    _install_versions_backend(monkeypatch, version_row=snapshot)
    version = asyncio.run(versions_handler.get_version("mem-1", 1, user=_alice()))
    assert "book" not in version.content and "hunter2" not in version.content
    if same:
        assert version.content == version.verbatim_content
        assert "chapter" not in version.content
    else:
        assert "chapter" in version.content
        assert "original transcript" in version.verbatim_content


def test_history_masks_body_with_unreadable_recorded_coordinates(monkeypatch):
    metadata = '{"secret_redact_spans": [[0, 4]], "details": ' + "[" * 101 + "0" + "]" * 101 + "}"
    body = "book chapter"
    snapshot = _version_row(content=body, verbatim_content=body, metadata=metadata)
    _install_versions_backend(monkeypatch, version_row=snapshot, version_rows=[snapshot])
    version = asyncio.run(versions_handler.get_version("mem-1", 1, user=_alice()))
    assert "[REDACTED]" in version.content and "[REDACTED]" in version.verbatim_content
    assert body not in version.content and body not in version.verbatim_content
    assert version.metadata is None
    assert versions_handler._history_text(snapshot, _alice()) == "[REDACTED]"


def test_root_get_version_is_also_masked(monkeypatch):
    """No history route grants a plaintext read — not even to root."""
    _install_versions_backend(monkeypatch, version_row=_version_row())

    version = asyncio.run(versions_handler.get_version("mem-1", 1, user=_root()))

    assert SECRET not in version.content
    assert MASKED_TEXT in version.content


def test_vault_namespace_version_is_not_found(monkeypatch):
    """A vault row is outside the visibility predicate: 404, never content."""
    _install_versions_backend(monkeypatch, version_row=None)

    with pytest.raises(HTTPException) as exc:
        asyncio.run(versions_handler.get_version("mem-1", 1, user=_alice()))
    assert exc.value.status_code == 404
    assert "DenylistSelfTest2NotReal99" not in str(exc.value.detail)


def test_list_versions_preview_is_masked(monkeypatch):
    """The 120-char content preview must not leak a short credential."""
    _install_versions_backend(
        monkeypatch,
        version_rows=[
            {
                "version_num": 1,
                "content": SECRET_TEXT,
                "snapshot_at": datetime(2026, 1, 1, 12, 0, 0),
                "snapshot_by": "alice",
                "change_type": "create",
                "branch": "main",
            }
        ],
    )

    summaries = asyncio.run(versions_handler.list_versions("mem-1", user=_alice()))

    assert len(summaries) == 1
    assert SECRET not in summaries[0].content_preview
    assert "[REDACTED]" in summaries[0].content_preview


def test_history_visibility_subtracts_the_vault_for_every_caller():
    """The history routes hand the repository the vault subtraction.

    Output masking is the last line of defence, not the first: a vault
    snapshot is outside the history read envelope, so list/get/diff never
    receive it in the first place. Both the root bypass and the non-root
    readable envelope carry ``DEFAULT_EXCLUDED_NAMESPACES``.
    """
    from mnemos.persistence.visibility import DEFAULT_EXCLUDED_NAMESPACES

    assert DEFAULT_EXCLUDED_NAMESPACES == ("vault",)

    for user in (_alice(), _root()):
        envelope = versions_handler._history_visibility(user)
        assert envelope.exclude_namespaces == DEFAULT_EXCLUDED_NAMESPACES


# ── versions.py: diff ───────────────────────────────────────────────────────


def test_non_root_diff_masks_both_sides(monkeypatch):
    conn = _VersionConn(
        diff_rows=[
            {"version_num": 1, "content": SECRET_TEXT},
            {"version_num": 2, "content": "the guest wifi password is hunter2-rotated for the lab"},
        ]
    )
    _install_pool(monkeypatch, conn)

    diff = asyncio.run(
        versions_handler.diff_versions(
            "mem-1", from_version=1, to_version=2, branch="main", user=_alice()
        )
    )

    assert SECRET not in diff.diff
    assert "[REDACTED]" in diff.diff


def test_root_diff_is_also_masked(monkeypatch):
    conn = _VersionConn(
        diff_rows=[
            {"version_num": 1, "content": SECRET_TEXT},
            {"version_num": 2, "content": "clean second version"},
        ]
    )
    _install_pool(monkeypatch, conn)

    diff = asyncio.run(versions_handler.diff_versions("mem-1", from_version=1, to_version=2, user=_root()))

    assert SECRET not in diff.diff


@pytest.mark.parametrize("same_text", [True, False])
def test_rest_preview_and_diff_use_snapshot_text_coordinates(monkeypatch, same_text):
    body = "book chapter"
    metadata = {"secret_redact_fields": {"verbatim_content": [[0, 4]]}}
    old = _version_row(content=body, verbatim_content=body if same_text else "notes", metadata=metadata)
    new = _version_row(version_num=2, content="a second edition", verbatim_content=None)
    _install_pool(monkeypatch, _VersionConn(diff_rows=[old, new]))

    summaries = asyncio.run(versions_handler.list_versions("mem-1", branch="main", user=_alice()))
    diff = asyncio.run(versions_handler.diff_versions("mem-1", 1, 2, branch="main", user=_alice()))

    expected = "[REDACTED] chapter" if same_text else body
    assert summaries[0].content_preview == expected
    assert f"-{expected}" in diff.diff


# ── versions.py: revert response ────────────────────────────────────────────


def _run_revert(monkeypatch, version_row, *, branch="main"):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    row = _memory_row(
        content=version_row["content"],
        metadata=version_row["metadata"],
        verbatim_content=version_row["verbatim_content"],
    )
    repo = SimpleNamespace(revert_memory=AsyncMock(return_value=row))

    @asynccontextmanager
    async def transactional():
        yield object()

    monkeypatch.setattr(
        "mnemos.core.lifecycle._persistence_backend",
        SimpleNamespace(transactional=transactional, memory_versions=repo, memories=None, memory_branches=None),
    )
    item = asyncio.run(versions_handler.revert_memory("mem-1", 1, user=_alice(), branch=branch))
    repo.revert_memory.assert_awaited_once()
    return item


def test_revert_response_is_masked(monkeypatch):
    """``revert_memory`` returns the live row: it must be masked."""
    item = _run_revert(monkeypatch, _version_row())

    assert SECRET not in item.content
    assert "[REDACTED]" in item.content


def test_main_revert_and_live_reads_combine_stored_and_current_spans(monkeypatch):
    from mnemos.domain.models import row_to_memory, rows_to_memories

    body = f"book chapter and {SECRET_TEXT}"
    metadata = {"secret_redact_fields": {"verbatim_content": [[0, 4]]}}
    fields = dict(content=body, verbatim_content=body, metadata=metadata)
    raw = _memory_row(**fields)
    reverted = _run_revert(monkeypatch, _version_row(**fields), branch="main")
    live = row_to_memory(raw, redact_secrets=True)
    (batch,) = asyncio.run(rows_to_memories([raw], redact_secrets=True, thread_threshold_bytes=0))
    expected = f"[REDACTED] chapter and {MASKED_TEXT}"

    for item in (reverted, live, batch):
        assert expected in item.content
        assert expected in item.verbatim_content


class _DagHistory:
    def __init__(self, *, commit_row=None, log_rows=None):
        self.commit_row = commit_row
        self.log_rows = log_rows or []
        self.memories = self
        self.memory_versions = self

    def transactional(self, **_kwargs):
        return _FakeVersionsTx()

    async def get_memory(self, tx, memory_id, **_kwargs):
        return {"id": memory_id}

    async def fetch_dag_log(self, tx, memory_id, branch, limit, user):
        return [{"parent_hash": None, **row} for row in self.log_rows]

    async def fetch_dag_commit(self, tx, memory_id, commit_hash, user):
        return self.commit_row


def _install_dag(monkeypatch, backend):
    monkeypatch.setattr("mnemos.core.lifecycle._persistence_backend", backend)


def _commit_row() -> dict:
    return {
        "commit_hash": "c1",
        "version_num": 1,
        "branch": "main",
        "content": SECRET_TEXT,
        "category": "solutions",
        "subcategory": None,
        "snapshot_at": datetime(2026, 1, 1, 12, 0, 0),
        "snapshot_by": "alice",
        "change_type": "create",
        "parent_hash": None,
    }


@pytest.mark.parametrize("user", [_alice(), _root()])
@pytest.mark.parametrize("field", ["content", "verbatim_content"])
def test_history_readers_apply_the_recorded_ranges(monkeypatch, user, field):
    from mnemos.mcp.tools.dag import _redact_history_content

    body = f"book chapter and {SECRET_TEXT}"
    metadata = {"secret_redact_fields": {field: [[0, 4]]}}
    row = _dag_version(content=body, verbatim_content=body, metadata=metadata)
    commit = {**_commit_row(), "content": body, "verbatim_content": body, "metadata": metadata}
    _install_dag(monkeypatch, _DagHistory(log_rows=[row], commit_row=commit))
    log = asyncio.run(dag_handler.get_memory_log("mem-1", branch="main", user=user))
    detail = asyncio.run(dag_handler.get_commit("mem-1", "c1", user=user))
    expected = f"[REDACTED] chapter and {MASKED_TEXT}"
    assert log[0].content == detail.content == _redact_history_content(row, user) == expected


def test_non_root_dag_log_masks_commit_content(monkeypatch):
    _install_dag(monkeypatch, _DagHistory(log_rows=[_dag_version()]))

    commits = asyncio.run(dag_handler.get_memory_log("mem-1", branch="main", user=_alice()))

    assert len(commits) == 1
    assert SECRET not in commits[0].content
    assert "[REDACTED]" in commits[0].content


def test_root_dag_log_is_also_masked(monkeypatch):
    _install_dag(monkeypatch, _DagHistory(log_rows=[_dag_version()]))

    commits = asyncio.run(dag_handler.get_memory_log("mem-1", branch="main", user=_root()))

    assert SECRET not in commits[0].content


def test_non_root_dag_commit_masks_content(monkeypatch):
    _install_dag(monkeypatch, _DagHistory(commit_row=_commit_row()))

    commit = asyncio.run(dag_handler.get_commit("mem-1", "c1", user=_alice()))

    assert SECRET not in commit.content
    assert "[REDACTED]" in commit.content


def test_root_dag_commit_is_also_masked(monkeypatch):
    _install_dag(monkeypatch, _DagHistory(commit_row=_commit_row()))

    commit = asyncio.run(dag_handler.get_commit("mem-1", "c1", user=_root()))

    assert SECRET not in commit.content


def test_vaulted_history_content_is_masked_not_returned(monkeypatch):
    """A vaulted-miss (row still in a default namespace) is masked on history."""
    _install_dag(monkeypatch, _DagHistory(log_rows=[_dag_version(content=VAULT_TEXT)]))

    commits = asyncio.run(dag_handler.get_memory_log("mem-1", branch="main", user=_alice()))

    assert "DenylistSelfTest2NotReal99" not in commits[0].content
    assert "[REDACTED]" in commits[0].content


# ── MCP dag tools ───────────────────────────────────────────────────────────


class _Agnostic:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, *_args):
        return False


@pytest.mark.asyncio
async def test_mcp_checkout_memory_masks_content(monkeypatch):
    from mnemos.mcp.tools import dag as mcp_dag

    class _Backend:
        def __init__(self):
            self.memories = SimpleNamespace(
                assert_memory_readable=self._readable,
                fetch_checkout_commit=self._checkout,
            )

        async def _readable(self, *_args, **_kwargs):
            return None

        async def _checkout(self, _tx, _memory_id, _commit_hash, _user):
            return {
                "commit_hash": "c1",
                "version_num": 1,
                "branch": "main",
                "content": SECRET_TEXT,
                "category": "solutions",
                "subcategory": None,
                "snapshot_at": datetime(2026, 1, 1, 12, 0, 0),
                "snapshot_by": "alice",
                "change_type": "create",
            }

        def transactional(self):
            return _Agnostic()

    monkeypatch.setattr(mcp_dag, "_get_persistence_backend", lambda: _Backend())

    result = await mcp_dag.tool_checkout_memory("mem-1", "c1", user=_alice())

    assert result["success"] is True
    assert SECRET not in result["content"]
    assert "[REDACTED]" in result["content"]


@pytest.mark.asyncio
async def test_mcp_diff_memory_commits_masks_content(monkeypatch):
    from mnemos.mcp.tools import dag as mcp_dag

    class _Backend:
        def __init__(self):
            self.memories = SimpleNamespace(
                assert_memory_readable=self._readable,
                fetch_diff_commit_pair=self._pair,
            )

        async def _readable(self, *_args, **_kwargs):
            return None

        async def _pair(self, _tx, _memory_id, _a, _b, _user):
            return (
                {"content": SECRET_TEXT, "version_num": 1},
                {"content": "clean second version", "version_num": 2},
            )

        def transactional(self):
            return _Agnostic()

    monkeypatch.setattr(mcp_dag, "_get_persistence_backend", lambda: _Backend())

    result = await mcp_dag.tool_diff_memory_commits("mem-1", "c1", "c2", user=_alice())

    assert result["success"] is True
    assert SECRET not in result["diff"]
    assert "[REDACTED]" in result["diff"]


@pytest.mark.asyncio
async def test_mcp_history_readers_share_snapshot_text_coordinates(monkeypatch):
    from mnemos.mcp.tools import dag as mcp_dag

    body = "book chapter"
    metadata = {"secret_redact_fields": {"verbatim_content": [[0, 4]]}}
    old = _dag_version(content=body, verbatim_content=body, metadata=metadata)
    new = _dag_version(content=body, verbatim_content="notes", metadata=metadata, version_num=2)

    async def readable(*args):
        pass

    async def old_version(*args):
        return old

    async def versions(*args):
        return [old, new]

    async def pair(*args):
        return old, new

    backend = SimpleNamespace(
        transactional=_Agnostic,
        memories=SimpleNamespace(
            assert_memory_readable=readable,
            fetch_memory_version=old_version,
            fetch_memory_versions=versions,
            fetch_checkout_commit=old_version,
            fetch_diff_commit_pair=pair,
        ),
    )
    monkeypatch.setattr(mcp_dag, "_get_persistence_backend", lambda: backend)
    user = _alice()
    numbered = await mcp_dag.tool_get_memory_version("mem-1", 1, user=user)
    listed = await mcp_dag.tool_list_memory_versions("mem-1", user=user)
    commit = await mcp_dag.tool_checkout_memory("mem-1", "c1", user=user)
    diff = await mcp_dag.tool_diff_memory_commits("mem-1", "c1", "c2", user=user)

    assert numbered["content"] == commit["content"] == "[REDACTED] chapter"
    assert [row["preview"] for row in listed["versions"]] == ["[REDACTED] chapter", body]
    assert "-[REDACTED] chapter" in diff["diff"] and f"+{body}" in diff["diff"]


# ── memories.py: PATCH response ─────────────────────────────────────────────


def test_update_memory_response_is_masked(monkeypatch):
    """The PATCH response returns the live row: mask its spans too."""
    stored: dict = {}

    class _Tx:
        pass

    class _Txn(_Agnostic):
        async def __aenter__(self):
            return _Tx()

    class _Backend:
        def __init__(self):
            self.memories = SimpleNamespace(get_memory=self._get, update_memory=self._update)

        async def _get(self, _tx, _memory_id, *, visibility, include_archived, for_update):
            assert include_archived and for_update
            return _memory_row()

        async def _update(self, _tx, _memory_id, *, visibility, fields):
            stored["fields"] = fields
            return _memory_row()

        def transactional(self):
            return _Txn()

    async def _noop(*_args, **_kwargs):
        return None

    async def _passthrough(*_args, **_kwargs):
        return _memory_row()

    monkeypatch.setattr(memories_route, "_backend_or_503", lambda: _Backend())
    monkeypatch.setattr(memories_route, "_maybe_set_pg_rls", _noop)
    monkeypatch.setattr(memories_route, "_attach_memory_tags_one", _passthrough)
    monkeypatch.setattr(memories_route, "_write_memory_mutation_audit_entry", _noop)
    monkeypatch.setattr(memories_route, "_invalidate_caches_after_mutation", _noop)
    monkeypatch.setattr(memories_route, "_publish_nats_with_timeout", _noop)

    item = asyncio.run(
        memories_route.update_memory(
            "mem-1",
            MemoryUpdateRequest(category="facts"),
            user=_alice(),
        )
    )

    assert SECRET not in item.content
    assert "[REDACTED]" in item.content


def test_list_versions_author_follows_the_body_rule(monkeypatch):
    """A summary shows the author field under the rule the preview follows."""
    _install_versions_backend(
        monkeypatch,
        version_rows=[
            {
                "version_num": 1,
                "content": "plain",
                "snapshot_at": datetime(2026, 1, 1, 12, 0, 0),
                "snapshot_by": SECRET_TEXT,
                "change_type": "create",
                "branch": "main",
            }
        ],
    )

    summaries = asyncio.run(versions_handler.list_versions("mem-1", user=_alice()))

    assert summaries[0].snapshot_by == MASKED_TEXT


def test_native_change_type_is_masked_on_history_reads(monkeypatch):
    from mnemos.mcp.tools import dag as mcp_dag

    row = _dag_version(change_type=SECRET_TEXT)
    _install_versions_backend(monkeypatch, version_rows=[row])
    user = _alice()
    (summary,) = asyncio.run(versions_handler.list_versions("mem-1", user=user))
    _install_dag(monkeypatch, _DagHistory(log_rows=[row]))
    (commit,) = asyncio.run(dag_handler.get_memory_log("mem-1", branch="main", user=user))
    version = versions_handler._row_to_version(row, redact_secrets=True)

    assert summary.change_type == commit.change_type == version.change_type == MASKED_TEXT
    assert mcp_dag._masked_history_row(row, user)["change_type"] == MASKED_TEXT
    assert row["change_type"] == SECRET_TEXT


@pytest.mark.parametrize("namespace", [None, ""])
def test_legacy_history_uses_its_own_namespace_for_masking(monkeypatch, namespace):
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    user = UserContext(user_id="admin", group_ids=[], role="root", namespace=VAULT_NAMESPACE, authenticated=True)
    row = _version_row(namespace=namespace, snapshot_by=SECRET_TEXT)
    _install_versions_backend(monkeypatch, version_rows=[row])
    (summary,) = asyncio.run(versions_handler.list_versions("mem-1", user=user))
    assert summary.content_preview == summary.snapshot_by == MASKED_TEXT
    assert dag_handler._history_label(SECRET_TEXT, user) == MASKED_TEXT

    _install_pool(monkeypatch, _VersionConn(diff_rows=[row, _version_row(version_num=2, content="other text")]))
    diff = asyncio.run(versions_handler.diff_versions("mem-1", from_version=1, to_version=2, user=user))
    assert MASKED_TEXT in diff.diff
    assert SECRET not in diff.diff


def test_history_label_matches_single_version_reads():
    """Branch listings and summaries share one rule for short history fields."""
    assert versions_handler.history_label(SECRET_TEXT, _alice()) == MASKED_TEXT
    assert versions_handler.history_label(SECRET_TEXT, _root()) == MASKED_TEXT
    assert versions_handler.history_label("alice", _alice()) == "alice"
    assert versions_handler.history_label(None, _alice()) is None
    assert dag_handler._history_label is versions_handler.history_label


def test_vault_data_stays_out_of_ordinary_live_rows():
    """Revert and merge share one rule for what may be copied into a live row."""
    from mnemos.core.secret_detection import VAULT_NAMESPACE, VAULTED_METADATA_KEY, leaves_vault
    from mnemos.persistence import revert

    marked = _version_row(metadata={VAULTED_METADATA_KEY: True})
    assert leaves_vault(marked, "alice-ns")
    assert leaves_vault(_version_row(metadata='{"%s": true}' % VAULTED_METADATA_KEY), "alice-ns")
    assert leaves_vault(_version_row(namespace=VAULT_NAMESPACE), "alice-ns")
    assert not leaves_vault(marked, VAULT_NAMESPACE)
    assert not leaves_vault(_version_row(), "alice-ns")
    assert revert.leaves_vault is leaves_vault
    from mnemos.persistence import dag_writes, postgres_dag

    assert dag_writes.leaves_vault is leaves_vault
    assert postgres_dag.leaves_vault is leaves_vault
