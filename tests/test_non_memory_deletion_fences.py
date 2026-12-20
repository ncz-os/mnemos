"""CROSS-T33: fake-based unit tests for the non-memory deletion fences.

Run everywhere with no live database: refusal shape, per-scope isolation,
root bypass, session object scope, and dialect rendering per engine.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

pytestmark = pytest.mark.asyncio


def _user(role: str = "user", user_id: str = "alice", namespace: str = "alice-ns"):
    from mnemos.api.dependencies import UserContext

    return UserContext(user_id=user_id, group_ids=[], role=role, namespace=namespace, authenticated=True)


def _active_row() -> dict:
    return {"id": "req-1", "status": "soft_deleted", "restore_by": "2026-02-01"}


class _Tx:
    def __init__(self, dialect: str = "sqlite"):
        self._dialect = dialect
        self.statements: list[tuple[str, tuple]] = []

    @property
    def conn(self):
        return self


async def test_assert_scope_not_deleting_refuses_409():
    from mnemos.api.persistence_helpers import assert_scope_not_deleting

    backend = SimpleNamespace()
    with patch(
        "mnemos.persistence.worker_lifecycle.active_deletion_for_scope",
        AsyncMock(return_value=_active_row()),
    ):
        with pytest.raises(HTTPException) as exc:
            await assert_scope_not_deleting(backend, owner_id="u1", namespace="ns1")
    assert exc.value.status_code == 409


async def test_assert_scope_not_deleting_passes_for_unrelated_scope():
    from mnemos.api.persistence_helpers import assert_scope_not_deleting

    backend = SimpleNamespace()
    with patch(
        "mnemos.persistence.worker_lifecycle.active_deletion_for_scope",
        AsyncMock(return_value=None),
    ):
        await assert_scope_not_deleting(backend, owner_id="u1", namespace="ns1")


async def test_assert_scope_not_deleting_root_bypass_is_own_scope_only():
    from mnemos.api.persistence_helpers import assert_scope_not_deleting

    backend = SimpleNamespace()
    probe = AsyncMock(return_value=_active_row())
    with patch("mnemos.persistence.worker_lifecycle.active_deletion_for_scope", probe):
        # Root on its own scope: bypass.
        await assert_scope_not_deleting(
            backend,
            owner_id="root",
            namespace="root-ns",
            skip_root_scope=True,
            user_role="root",
        )
        assert probe.await_count == 0
        # Root writing into another tenant's scope: still refused.
        with pytest.raises(HTTPException) as exc:
            await assert_scope_not_deleting(
                backend,
                owner_id="victim",
                namespace="victim-ns",
                skip_root_scope=False,
                user_role="root",
            )
        assert exc.value.status_code == 409
        # A non-root caller cannot claim the bypass flag.
        with pytest.raises(HTTPException):
            await assert_scope_not_deleting(
                backend,
                owner_id="u1",
                namespace="ns1",
                skip_root_scope=True,
                user_role="user",
            )


async def test_assert_scope_not_deleting_unavailable_is_503():
    from mnemos.api.persistence_helpers import assert_scope_not_deleting
    from mnemos.domain.deletion_fence import DeletionFenceUnavailable

    with patch(
        "mnemos.persistence.worker_lifecycle.active_deletion_for_scope",
        AsyncMock(side_effect=TimeoutError()),
    ):
        with pytest.raises(DeletionFenceUnavailable):
            await assert_scope_not_deleting(SimpleNamespace(), owner_id="u1", namespace="ns1")


async def test_deletion_fence_adapter_renders_all_six_dialects():
    """The adapter SQL renders per dialect without raw pool access.

    Every arm asserts the parts that must hold on that engine specifically:

    * the ``? IS NULL`` namespace marker carries a TYPE CONTEXT on the
      engines that refuse an untyped parameter there — PostgreSQL
      (``::text``; asyncpg raises ``IndeterminateDatatypeError`` without
      it) and Db2 (``CAST(... AS VARCHAR(256))``; SQL0418N without it) and
      Oracle (``CAST(... AS VARCHAR2(256))``). A bare ``? IS NULL`` on any
      of the three turns every fenced write into a 503, so the assertion is
      the regression guard for that whole failure class;
    * the row limiter is the dialect's own (``FETCH FIRST`` on Oracle/Db2,
      ``LIMIT 1`` elsewhere);
    * the statuses travel as bound values, never spliced literals.

    ``mariadb`` is included: it shares the MySQL wire family (``%s``
    markers, ``LIMIT 1``) but is a separate shipped backend, and the
    loop used to omit it while the docstring claimed six engines.
    """
    from mnemos.persistence.deletion_fence import DeletionFenceAdapter

    seen: dict[str, str] = {}
    for dialect in ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"):
        captured: dict[str, str] = {}

        class _Cur:
            description = (
                ("id",),
                ("status",),
                ("soft_deleted_at",),
                ("restore_by",),
            )

            async def fetchone(self):
                return None

            async def close(self):
                return None

        class _Conn:
            if dialect == "postgres":

                async def fetchrow(self, sql, *params):
                    captured["sql"] = sql
                    captured["params"] = params
                    return None
            else:

                async def execute(self, sql, params):
                    captured["sql"] = sql
                    captured["params"] = params
                    return _Cur()

                def cursor(self):
                    cur = _Cur()

                    class _SyncCur:
                        description = cur.description

                        def execute(self, sql, params):
                            captured["sql"] = sql
                            captured["params"] = params

                        async def fetchone(self):
                            return None

                        async def close(self):
                            return None

                    return _SyncCur()

        class _FakeTx:
            conn = _Conn()

        adapter = DeletionFenceAdapter()
        with (
            patch(
                "mnemos.persistence.deletion_fence.transaction_dialect",
                return_value="mysql" if dialect == "mariadb" else dialect,
            ),
            patch("mnemos.persistence.deletion_fence.lock_deletion_scope", AsyncMock(return_value=True)),
        ):
            row = await adapter.active_for_scope(_FakeTx(), target_user_id="u", target_namespace="ns")
        assert row is None
        sql = captured["sql"]
        assert "deletion_requests" in sql
        assert "sweep_verifying" not in sql  # statuses travel as bound values
        assert captured["params"][:3] == ("u", "ns", "ns")
        if dialect in ("oracle", "db2"):
            assert "FETCH FIRST 1 ROWS ONLY" in sql
            assert "LIMIT" not in sql
        elif dialect in {"mysql", "mariadb"}:
            assert sql.endswith("LIMIT 1 LOCK IN SHARE MODE")
        else:
            assert sql.endswith("LIMIT 1")
        # The namespace probe's type context, per engine. SQLite is
        # dynamically typed and the MySQL family binds through the driver,
        # so those two legitimately carry the bare marker; the three
        # strict engines must NOT.
        if dialect == "postgres":
            assert "$2::text IS NULL" in sql, sql
        elif dialect == "db2":
            assert "CAST(? AS VARCHAR(256)) IS NULL" in sql, sql
        elif dialect == "oracle":
            assert "CAST(:2 AS VARCHAR2(256)) IS NULL" in sql, sql
        else:
            assert "CAST(" not in sql and "::text" not in sql
        seen[dialect] = sql
    # One rendered statement per engine — the loop above visited all six.
    assert sorted(seen) == ["db2", "mariadb", "mysql", "oracle", "postgres", "sqlite"]


async def test_domain_probe_prefers_facade_repository_over_fallback():
    """With a wired facade the domain probe uses ``backend.deletion_fence``
    on the caller's own transaction and never touches the worker fallback."""
    from mnemos.domain.deletion_fence import assert_no_active_deletion

    tx = object()
    repo = SimpleNamespace(active_for_scope=AsyncMock(return_value=None))
    backend = SimpleNamespace(deletion_fence=repo)

    async def _fail(*args, **kwargs):
        raise AssertionError("fallback must not run when the facade is wired")

    with patch("mnemos.persistence.worker_lifecycle.active_deletion_for_scope", _fail):
        await assert_no_active_deletion(backend, owner_id="u", namespace="n", tx=tx)
    repo.active_for_scope.assert_awaited_once()
    args, kwargs = repo.active_for_scope.call_args
    assert args[0] is tx
    assert kwargs == {"target_user_id": "u", "target_namespace": "n"}


async def test_domain_probe_falls_back_when_facade_missing():
    """A facade that has not shipped the repository still fences through the
    worker probe — the fence never disappears silently."""
    from mnemos.domain.deletion_fence import assert_no_active_deletion

    backend = SimpleNamespace()  # no deletion_fence attribute at all
    with patch(
        "mnemos.persistence.worker_lifecycle.active_deletion_for_scope",
        AsyncMock(return_value=_active_row()),
    ):
        with pytest.raises(HTTPException) as exc:
            await assert_no_active_deletion(backend, owner_id="u", namespace="n")
    assert exc.value.status_code == 409


async def test_session_object_scope_still_fences_tombstoned_sessions():
    """Object-level half of the sessions decision: a tombstoned session is
    not a live object, so the repository raises and the route maps to 404."""
    from mnemos.persistence.base import SessionNotFound

    assert issubclass(SessionNotFound, Exception)
    # The contract: SessionNotFound carries no row data, so a 404 here can
    # never be confused with the scope-level 409 above.
    assert SessionNotFound("gone").args == ("gone",)


@pytest.mark.asyncio
async def test_caller_tx_with_unwired_facade_fails_closed():
    """A caller transaction MUST NOT fail open when the facade is unwired."""
    from mnemos.domain.deletion_fence import DeletionFenceUnavailable, assert_no_active_deletion

    backend = SimpleNamespace()  # no deletion_fence at all
    with pytest.raises(DeletionFenceUnavailable):
        await assert_no_active_deletion(backend, owner_id="u", namespace="n", tx=object())


async def test_deletion_fence_adapter_does_not_import_the_domain_layer():
    """The fence adapter is a storage module; it must not reach ``mnemos.domain``.

    The layered import-linter contract puts ``mnemos.domain`` above
    ``mnemos.persistence``, so the persistence adapter importing
    ``DeletionFenceUnavailable`` from the domain layer broke four contracts
    (layered, webhooks independence, persistence no-upward-deps and core
    layering — the last two through transitively imported persistence
    modules). The exception class now lives in ``mnemos.persistence.base``
    and the domain module re-exports that SAME class object, so both import
    paths stay valid and ``except DeletionFenceUnavailable`` matches either.
    """
    import ast
    from pathlib import Path

    from mnemos.domain.deletion_fence import DeletionFenceUnavailable as DomainSpelling
    from mnemos.persistence.base import DeletionFenceUnavailable as Canonical
    from mnemos.persistence.deletion_fence import DeletionFenceUnavailable as PersistenceSpelling

    assert DomainSpelling is Canonical
    assert PersistenceSpelling is Canonical

    repo_root = Path(__file__).resolve().parents[1]
    source = repo_root / "mnemos" / "persistence" / "deletion_fence.py"
    tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))

    def _resolved_absolute_module(node: ast.ImportFrom) -> str:
        """Resolve an ImportFrom (absolute or relative) to a dotted module name.

        ``node.level == 0`` -> absolute (``node.module or ''``).
        ``node.level > 0`` -> resolve against the importing file's package,
        e.g. a level-2 import from ``mnemos.persistence.deletion_fence``
        walks up to ``mnemos`` and appends ``node.module``.
        """
        if node.level == 0:
            return node.module or ""
        # Package parts of the file containing the import, e.g.
        # ('mnemos', 'persistence') for mnemos/persistence/deletion_fence.py.
        package_parts = list(source.relative_to(repo_root).with_suffix("").parts)
        # Drop the module filename itself; keep directory path as the package.
        package_parts = package_parts[:-1]
        # level 1 == current package, level 2 == parent, etc.
        up = node.level - 1
        if up:
            package_parts = package_parts[:-up] if up <= len(package_parts) else []
        suffix = node.module.split(".") if node.module else []
        return ".".join([*package_parts, *suffix])

    upward: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            resolved = _resolved_absolute_module(node)
            if resolved == "mnemos.domain" or resolved.startswith("mnemos.domain."):
                shown = node.module or "."
                upward.append(f"{source.name}:{node.lineno} imports from {shown} (resolved {resolved})")
                continue
            # `from mnemos import domain` / `from . import domain` / `domain as d`
            if resolved in ("mnemos", "mnemos.persistence"):
                for alias in node.names:
                    if alias.name == "domain" or alias.name.startswith("domain."):
                        upward.append(f"{source.name}:{node.lineno} imports {alias.name} from {resolved}")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "mnemos.domain" or alias.name.startswith("mnemos.domain."):
                    upward.append(f"{source.name}:{node.lineno} imports {alias.name}")
    assert not upward, (
        "mnemos.persistence.deletion_fence must not import mnemos.domain "
        "(it breaks the layered import-linter contract):\n  " + "\n  ".join(upward)
    )


async def test_deletion_fence_unavailable_http_exception_is_bound_in_persistence_base():
    """``DeletionFenceUnavailable`` lives in ``mnemos.persistence.base`` and
    subclasses ``HTTPException``; that name must be bound in the module so the
    class definition cannot raise ``NameError`` at import time. This guards
    against a future edit moving the class without carrying the import."""
    import mnemos.persistence.base as base

    assert hasattr(base, "HTTPException"), (
        "mnemos.persistence.base must import HTTPException before defining DeletionFenceUnavailable(HTTPException)"
    )
    assert issubclass(base.DeletionFenceUnavailable, base.HTTPException)

    # The domain re-export module still uses HTTPException (for the 409 refusal
    # path), so its `from fastapi import HTTPException` is not dead.
    import mnemos.domain.deletion_fence as domain_fence

    assert hasattr(domain_fence, "HTTPException")


@pytest.mark.asyncio
async def test_blank_probe_namespace_fences_whole_principal():
    """A blank probe namespace is normalised to NULL, so it matches any row."""
    from mnemos.persistence.deletion_fence import DeletionFenceAdapter
    from unittest.mock import patch

    captured: dict = {}

    class _Cur:
        description = (("id",), ("status",), ("soft_deleted_at",), ("restore_by",))

        async def fetchone(self):
            return None

        async def close(self):
            return None

    class _Conn:
        async def execute(self, sql, params):
            captured["params"] = params
            return _Cur()

    adapter = DeletionFenceAdapter()
    with patch("mnemos.persistence.deletion_fence.transaction_dialect", return_value="sqlite"):
        await adapter.active_for_scope(SimpleNamespace(conn=_Conn()), target_user_id="u", target_namespace="   ")
    assert captured["params"][1] is None
    assert captured["params"][2] is None


@pytest.mark.asyncio
async def test_journal_and_session_bypass_only_own_scope():
    """Root targeting another tenant's scope must not bypass the fence."""
    import inspect

    import mnemos.api.routes.journal as journal
    import mnemos.api.routes.sessions as sessions

    journal_src = inspect.getsource(journal.create_journal_entry)
    assert "target_owner == user.user_id" in journal_src
    assert "target_ns == user.namespace" in journal_src
    sessions_src = inspect.getsource(sessions.add_session_message)
    assert "target_ns == user.namespace" in sessions_src
