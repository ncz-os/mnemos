"""Admin lifecycle boundary: SQL lives below the persistence layer.

Validates that ``mnemos/domain/admin_lifecycle_repo.py`` carries no
storage-adapter SQL and that ``mnemos/persistence/admin_lifecycle.py``
carries the relocated bodies with unchanged behaviour. The domain module
must remain a compatibility forwarder; the route module must resolve the
repository from the persistence package, never from the domain path.

The AST checks below prove the *location* of the SQL; the functional
tests at the end of this file execute the relocated Postgres driver
bodies (``_pg_archive_memory``, ``_pg_restore_memory``, and the pg
branch of ``restore_soft_deleted_request``) against recording test
doubles so parameter binding and asyncpg placeholder usage are caught,
not just parsed.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOMAIN_PATH = ROOT / "mnemos" / "domain" / "admin_lifecycle_repo.py"
PERSISTENCE_PATH = ROOT / "mnemos" / "persistence" / "admin_lifecycle.py"

# Asyncpg-shaped driver calls that belong to a persistence adapter, not to
# the domain layer.
DOMAIN_FORBIDDEN_CALLS = {
    "conn.fetch",
    "conn.fetchrow",
    "conn.fetchval",
    "conn.execute",
    "pool.acquire",
}

PERSISTENCE_PUBLIC_METHODS = {
    "sweep_for_archival",
    "archive_memory",
    "fetch_memory_archive_state",
    "fetch_memory_archive_snapshot",
    "restore_memory",
    "fetch_persephone_status",
    "reload_graeae_providers",
    "fetch_deletion_log",
    "create_deletion_request",
    "list_deletion_requests",
    "get_deletion_request",
    "confirm_deletion_request",
    "cancel_deletion_request",
    "fetch_deletion_request_status",
    "lock_deletion_request",
    "restore_soft_deleted_request",
    "force_purge_soft_deleted_request",
}


def _call_names(tree: ast.AST) -> set[str]:
    names: set[str] = set()

    def dotted(node: ast.AST) -> str | None:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            parent = dotted(node.value)
            return f"{parent}.{node.attr}" if parent else node.attr
        return None

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = dotted(node.func)
            if name:
                names.add(name)
    return names


def _method_defs(tree: ast.AST) -> dict[str, ast.AsyncFunctionDef]:
    found: dict[str, ast.AsyncFunctionDef] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "AdminLifecycleRepository":
            for item in node.body:
                if isinstance(item, ast.AsyncFunctionDef):
                    found[item.name] = item
    return found


def test_admin_lifecycle_storage_lives_below_persistence() -> None:
    """Domain module must forward; persistence module must own the SQL."""
    assert PERSISTENCE_PATH.exists(), (
        "mnemos/persistence/admin_lifecycle.py must exist: the admin "
        "lifecycle storage adapters belong below the persistence layer"
    )
    domain_tree = ast.parse(DOMAIN_PATH.read_text(encoding="utf-8"))
    persistence_tree = ast.parse(PERSISTENCE_PATH.read_text(encoding="utf-8"))

    domain_calls = _call_names(domain_tree)
    assert not (domain_calls & DOMAIN_FORBIDDEN_CALLS), (
        "mnemos/domain/admin_lifecycle_repo.py still carries storage-adapter "
        f"calls: {sorted(domain_calls & DOMAIN_FORBIDDEN_CALLS)}"
    )
    domain_defined = _method_defs(domain_tree)
    assert not domain_defined, (
        "mnemos/domain/admin_lifecycle_repo.py must remain a pure forwarder "
        f"with no storage methods of its own: found {sorted(domain_defined)}"
    )
    from mnemos.domain.admin_lifecycle_repo import AdminLifecycleRepository as _Forwarded
    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository as _Owned

    assert _Forwarded is _Owned, (
        "mnemos/domain/admin_lifecycle_repo.py must re-export the persistence "
        "AdminLifecycleRepository without subclassing or copying"
    )
    domain_methods = {name for name in dir(_Forwarded) if not name.startswith("__")}
    assert domain_methods >= PERSISTENCE_PUBLIC_METHODS, (
        "domain forwarder must keep the full AdminLifecycleRepository surface: "
        f"missing {sorted(PERSISTENCE_PUBLIC_METHODS - domain_methods)}"
    )
    persistence_methods = _method_defs(persistence_tree)
    assert set(persistence_methods) >= PERSISTENCE_PUBLIC_METHODS, (
        "mnemos/persistence/admin_lifecycle.py must carry every lifecycle "
        f"method: missing {sorted(PERSISTENCE_PUBLIC_METHODS - set(persistence_methods))}"
    )


def test_admin_lifecycle_route_resolves_repository_from_persistence() -> None:
    """The admin route must import the repository from the persistence layer."""
    from mnemos.api.routes import admin

    assert type(admin._admin_lifecycle_repo).__module__.startswith("mnemos.persistence"), (
        "admin routes must resolve AdminLifecycleRepository from "
        "mnemos.persistence, not from mnemos.domain"
    )


def test_admin_lifecycle_moved_bodies_are_ast_equivalent() -> None:
    """Relocated method bodies must carry the storage logic, not the domain.

    Each public method must be defined on the persistence adapter and its
    body must reach storage through the dialect-neutral ``_Ops`` handle
    (``_ops``, ``ops.fetchone``/``ops.fetchall``/``ops.execute``/
    ``ops.scalar``) or a sibling lifecycle helper. The domain module stays a
    forwarder (proven above), so the SQL can only live here.

    Reason for the change (was: assert private ``self._portable_*`` /
    ``self._pg_*`` dispatch methods): the adapter no longer splits into a
    portable body plus a hand-written asyncpg body. One statement is written
    once in the neutral ``?`` template and rendered per dialect by
    ``worker_lifecycle._Ops``, so the private dispatchers this test used to
    require no longer exist. The intent — every method's body reaches
    storage from the persistence module — is unchanged.
    """
    domain_text = DOMAIN_PATH.read_text(encoding="utf-8")
    ast.parse(domain_text)
    assert "mnemos.persistence.admin_lifecycle" in domain_text, (
        "domain forwarder must import from mnemos.persistence.admin_lifecycle"
    )
    persistence_tree = ast.parse(PERSISTENCE_PATH.read_text(encoding="utf-8"))
    persistence_methods = _method_defs(persistence_tree)
    storage_calls = {
        "_ops",
        "ops.fetchone",
        "ops.fetchall",
        "ops.execute",
        "ops.scalar",
        "hard_delete_portable",
        "restore_portable",
    }
    for name in sorted(PERSISTENCE_PUBLIC_METHODS):
        assert name in persistence_methods, (
            f"mnemos.persistence.admin_lifecycle must define {name}"
        )
        persistence_calls = _call_names(persistence_methods[name])
        if name == "reload_graeae_providers":
            # Registry reload consumes records, not a pool and not row SQL.
            assert "engine.reload_from_records" in persistence_calls, (
                "reload_graeae_providers must hand repository records to the "
                "engine, never read a pool"
            )
            assert not persistence_calls & {"ops.fetchone", "ops.fetchall", "ops.execute"}, (
                "reload_graeae_providers must not run row SQL"
            )
            continue
        assert persistence_calls & storage_calls, (
            f"mnemos.persistence.admin_lifecycle.AdminLifecycleRepository.{name} "
            "must carry the relocated storage body (route through _Ops)"
        )


# ---------------------------------------------------------------------------
# Functional execution of the adapter against driver-shaped doubles
# ---------------------------------------------------------------------------
#
# The AST checks above only prove *where* the SQL lives. These tests drive the
# real adapter bodies against recording asyncpg-shaped doubles so parameter
# binding and placeholder rendering are verified, not just parsed.
#
# Reason for the rewrite (was: drive the removed ``_pg_archive_memory`` /
# ``_pg_restore_memory`` helpers directly): those helpers are gone. The same
# behaviours they guarded — parameter order on the restore UPDATE, zero-row
# rejection, asyncpg ``$N`` rendering end to end, and no ``?`` leaking to
# asyncpg — are now asserted through the public methods that the routes call.


class _FakeConn:
    """Recording asyncpg-shaped connection double."""

    def __init__(self, *, fetchrow_result=None, fetchall_result=None, execute_results=None):
        self.fetchrow_calls: list[tuple[str, tuple]] = []
        self.fetchall_calls: list[tuple[str, tuple]] = []
        self.execute_calls: list[tuple[str, tuple]] = []
        self._fetchrow_result = fetchrow_result
        self._fetchall_result = fetchall_result
        self._execute_results = list(execute_results or [])
        self._execute_index = 0

    async def fetchrow(self, sql, *params):
        self.fetchrow_calls.append((sql, params))
        return self._fetchrow_result

    async def fetch(self, sql, *params):
        self.fetchall_calls.append((sql, params))
        return self._fetchall_result

    async def execute(self, sql, *params):
        self.execute_calls.append((sql, params))
        if self._execute_results:
            result = self._execute_results[self._execute_index]
            self._execute_index += 1
            return result
        return "UPDATE 1"


class _FakePostgresTx:
    """Transaction wrapper whose class name resolves the ``postgres`` dialect."""

    def __init__(self, conn):
        self.conn = conn


def _archive_join_row():
    from mnemos.persistence.archive_format import (
        ARCHIVE_SCHEMA_VERSION,
        _compress_payload,
    )

    memory = {"content": "restored", "verbatim_content": None, "metadata": {}}
    payload = {"schema_version": ARCHIVE_SCHEMA_VERSION, "memory": memory, "archived_at": None}
    compressed, _original = _compress_payload(payload)
    return {
        "id": "mem-1",
        "archived_at": "2026-01-01T00:00:00+00:00",
        "owner_id": "owner-A",
        "namespace": "ns-A",
        "compressed_content": compressed,
        "compression_algo": "zstd",
    }


@pytest.mark.asyncio
async def test_restore_memory_binds_values_in_statement_order():
    """The restore UPDATE must bind SET values, then memory_id, then the
    owner/namespace filters — exactly the predicate order, rendered as ``$N``
    for asyncpg with memory_id owning the ``id`` predicate index."""
    pytest.importorskip("zstandard", reason="archive compression requires zstandard")

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    for owner, namespace in [
        (None, None),
        ("owner-A", None),
        (None, "ns-A"),
        ("owner-A", "ns-A"),
    ]:
        conn = _FakeConn(fetchrow_result=_archive_join_row())
        await AdminLifecycleRepository().restore_memory(
            _FakePostgresTx(conn),
            "mem-1",
            "restorer",
            expected_owner_id=owner,
            expected_namespace=namespace,
        )

        sql, params = next(
            (s, p) for s, p in conn.execute_calls if s.startswith("UPDATE memories SET content")
        )
        # The rendered statement must speak asyncpg, never the neutral '?'.
        assert "?" not in sql.replace("$", "")
        # SET: content($1), verbatim($2), metadata($3), updated($4); the
        # first WHERE predicate id is $5. Filter predicates follow it in the
        # same order they were appended, so their marker index and the bound
        # value index are derived from ``filters`` rather than hardcoded —
        # this covers owner-only, namespace-only, and both-bound cases without
        # assuming which filters are present.
        filters = []
        if owner is not None:
            filters.append(("owner_id", owner))
        if namespace is not None:
            filters.append(("namespace", namespace))
        assert "id = $5" in sql
        for offset, (column, value) in enumerate(filters):
            marker = 6 + offset
            assert f"{column} = ${marker}" in sql
            assert params[4 + offset + 1] == value
        assert params[4] == "mem-1"


@pytest.mark.asyncio
@pytest.mark.parametrize("owner, namespace", [("owner-A ", "ns-A"), ("owner-A", "ns-A ")])
async def test_restore_checks_exact_scope_again_on_the_locked_row(owner, namespace):
    pytest.importorskip("zstandard")
    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    conn = _FakeConn(fetchrow_result=_archive_join_row())
    with pytest.raises(ValueError, match="ownership or namespace"):
        await AdminLifecycleRepository().restore_memory(
            _FakePostgresTx(conn), "mem-1", "restorer",
            expected_owner_id=owner, expected_namespace=namespace,
        )
    assert not conn.execute_calls


@pytest.mark.asyncio
async def test_restore_memory_rejects_zero_row_update():
    """UPDATE 0 must raise RuntimeError rather than silently succeed."""
    pytest.importorskip("zstandard", reason="archive compression requires zstandard")

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    conn = _FakeConn(fetchrow_result=_archive_join_row(), execute_results=["SELECT 1", "UPDATE 0"])
    with pytest.raises(RuntimeError, match="was not restored"):
        await AdminLifecycleRepository().restore_memory(
            _FakePostgresTx(conn), "mem-1", "restorer"
        )


@pytest.mark.asyncio
async def test_archive_memory_uses_asyncpg_positional_markers():
    """The archive body must use $N asyncpg markers end-to-end, with the
    insert column count matching its placeholder count."""
    pytest.importorskip("zstandard", reason="archive compression requires zstandard")

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    live_row = {
        "id": "mem-1",
        "content": "live text",
        "metadata": {"k": "v"},
        "verbatim_content": None,
        "owner_id": "owner-A",
        "namespace": "ns-A",
        "archived_at": None,
        "deleted_at": None,
    }
    conn = _FakeConn(fetchrow_result=live_row)
    await AdminLifecycleRepository().archive_memory(_FakePostgresTx(conn), "mem-1", "archiver")

    select_sql, select_params = conn.fetchrow_calls[0]
    assert "id = $1" in select_sql
    assert select_params == ("mem-1",)

    insert_sql, insert_params = next(
        (s, p) for s, p in conn.execute_calls if s.startswith("INSERT INTO memory_archive")
    )
    # Every marker must be asyncpg; none may be a bare '?'.
    assert "?" not in insert_sql.replace("$", "")
    # Column count equals placeholder count equals bound value count.
    columns = insert_sql[insert_sql.index("(") + 1 : insert_sql.index(")")]
    assert columns.count(",") + 1 == len(insert_params)

    update_sql, update_params = next(
        (s, p) for s, p in conn.execute_calls if s.startswith("UPDATE memories SET content")
    )
    assert "WHERE id = $4" in update_sql
    assert update_params[3] == "mem-1"


@pytest.mark.asyncio
async def test_restore_soft_deleted_request_claims_transition_before_scope():
    """The status transition must be claimed before the scope is restored.

    If the guarded UPDATE matches no row (the request is no longer
    ``soft_deleted``), the method returns ``None`` and never touches the
    target's memories, so a losing caller cannot resurrect rows behind a
    request that did not transition.
    """
    from unittest import mock

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    calls: list[str] = []

    async def _fake_restore(tx_arg, *, user_id, namespace, soft_deleted_at, memories=None):
        calls.append("restore_scope")
        return {"memories": 1}

    conn = _FakeConn(execute_results=["UPDATE 0"])
    with mock.patch(
        "mnemos.persistence.worker_lifecycle.restore_soft_deleted_target", _fake_restore
    ):
        result = await AdminLifecycleRepository().restore_soft_deleted_request(
            _FakePostgresTx(conn),
            request_id="req-1",
            existing={
                "target_user_id": "owner-A",
                "target_namespace": "ns-A",
                "soft_deleted_at": "2026-01-01T00:00:00+00:00",
            },
        )

    assert result is None
    assert calls == [], "scope must not be restored when the transition did not claim"
    update_sql, update_params = conn.execute_calls[0]
    assert "?" not in update_sql.replace("$", "")
    assert "status = 'soft_deleted'" in update_sql
    assert update_params[-1] == "req-1"


@pytest.mark.asyncio
async def test_force_purge_records_request_id_in_source():
    """The purge audit source must carry the request id and the delete must
    target exactly ``request_id`` even when ``existing`` is stale."""
    from unittest import mock

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    captured: dict[str, dict] = {}

    async def _fake_hard_delete(tx_arg, request, *, records=None):
        captured["request"] = request
        return {"memories": 1}

    conn = _FakeConn(fetchrow_result={"id": "req-1", "status": "hard_deleted"})
    stale = {
        "id": "some-other-id",
        "target_user_id": "owner-A",
        "target_namespace": "ns-A",
    }
    with mock.patch(
        "mnemos.persistence.worker_lifecycle.hard_delete_target", _fake_hard_delete
    ):
        await AdminLifecycleRepository().force_purge_soft_deleted_request(
            _FakePostgresTx(conn),
            request_id="req-1",
            existing=stale,
            requested_by="root",
            reason="legal hold",
        )

    assert captured["request"]["source"] == ["admin.force_purge_deletion_request", "req-1"]
    assert captured["request"]["id"] == "req-1"


@pytest.mark.asyncio
async def test_create_deletion_request_fences_overlap_on_postgres():
    """Creating a deletion request must take a Postgres transaction-scoped
    advisory lock before the overlap check, so two creators for the same
    user cannot both pass the check and insert overlapping rows."""
    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    captured: list[str] = []

    async def _fetchrow(sql, *params):
        # Overlap check returns no row; read-back returns the new request.
        if "WHERE id" in sql:
            return {"id": "req-new"}
        return None

    async def _execute(sql, *params):
        captured.append(sql)
        if sql.lstrip().upper().startswith("INSERT"):
            return "INSERT 0 1"
        return "SELECT 1"

    conn = _FakeConn()
    conn.fetchrow = _fetchrow
    conn.execute = _execute

    await AdminLifecycleRepository().create_deletion_request(
        _FakePostgresTx(conn),
        target_user_id="alice",
        target_namespace=None,
        requested_by="root",
        notes=None,
    )

    advisory = [sql for sql in captured if "pg_advisory_xact_lock" in sql.lower()]
    assert advisory, "create_deletion_request must take pg_advisory_xact_lock on postgres"
    insert_idx = next(i for i, sql in enumerate(captured) if sql.lstrip().upper().startswith("INSERT"))
    lock_idx = captured.index(advisory[0])
    assert lock_idx < insert_idx, "the advisory lock must precede the insert"


@pytest.mark.asyncio
async def test_restore_memory_locks_live_row_on_postgres():
    """The restore read must lock the live ``memories`` row (``FOR UPDATE OF
    m``) so a concurrent archive/delete cannot change it between the read and
    the guarded UPDATE. SQLite has no row locks and must omit the clause."""
    pytest.importorskip("zstandard", reason="archive compression requires zstandard")

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    conn = _FakeConn(fetchrow_result=_archive_join_row())
    await AdminLifecycleRepository().restore_memory(_FakePostgresTx(conn), "mem-1", "restorer")

    select_sql, _params = conn.fetchrow_calls[0]
    assert "FOR UPDATE OF m, a" in select_sql, (
        f"postgres restore read must lock the live memories row; got:\n{select_sql}"
    )


def test_advisory_lock_key_is_signed_64_bit():
    """The advisory-lock key must land inside PostgreSQL's signed 64-bit range
    and be a stable, collision-resistant function of the target id."""
    from mnemos.persistence.admin_lifecycle import _advisory_lock_key

    lo, hi = -(1 << 63), (1 << 63) - 1
    seen: set[int] = set()
    for i in range(2000):
        key = _advisory_lock_key(f"user-{i}")
        assert lo <= key <= hi, f"advisory key {key} outside signed 64-bit range"
        seen.add(key)
    # Distinct inputs must not collapse onto the same key in a small sample.
    assert len(seen) == 2000, "advisory keys collided in a 2000-sample"
    # Deterministic: the same target always maps to the same key.
    assert _advisory_lock_key("alice") == _advisory_lock_key("alice")


def test_sweep_fence_rejects_unrecognised_fragment():
    """The eligibility sweep fence is spliced into SQL, so it is validated
    against its closed shape; a fragment carrying a quote or statement
    separator is refused instead of reaching the statement text."""
    import pytest as _pytest

    from mnemos.persistence.admin_lifecycle import _assert_fence_fragment

    # Legitimate fence shapes pass unchanged.
    _assert_fence_fragment("")
    _assert_fence_fragment("federation_source IS NULL")
    _assert_fence_fragment("m.federation_source IS NULL")

    for bad in ("1=1 OR 'x'='x'", "federation_source IS NULL; DROP TABLE t", "x IS NULL--"):
        with _pytest.raises(ValueError):
            _assert_fence_fragment(bad)


@pytest.mark.asyncio
async def test_create_deletion_request_binds_status_values():
    """The active-status ``IN (...)`` guard must carry bound parameters, not
    interpolated status literals: no ``status IN ('...')`` text reaches SQL."""
    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    captured: list[str] = []

    async def _fetchrow(sql, *params):
        if "WHERE id" in sql:
            return {"id": "req-new"}
        captured.append(sql)
        return None

    async def _execute(sql, *params):
        return "SELECT 1"

    conn = _FakeConn()
    conn.fetchrow = _fetchrow
    conn.execute = _execute

    await AdminLifecycleRepository().create_deletion_request(
        _FakePostgresTx(conn),
        target_user_id="alice",
        target_namespace=None,
        requested_by="root",
        notes=None,
    )

    overlap_sql = next(sql for sql in captured if "target_user_id" in sql)
    assert "status IN ('" not in overlap_sql, (
        f"status values must be bound, not interpolated; got:\n{overlap_sql}"
    )
    assert "status IN ($2," in overlap_sql, (
        f"the IN (...) guard must use bound markers; got:\n{overlap_sql}"
    )


# ── row locks and dialect-specific SQL shape ─────────────────────────────────


class _RecordingOps:
    """Stand-in for the dialect-neutral operation handle, recording SQL."""

    def __init__(self, dialect: str, *, row=None):
        self.dialect = dialect
        self.fetchone_sql: list[str] = []
        self.fetchall_sql: list[str] = []
        self._row = row

    async def fetchone(self, sql, *params):
        self.fetchone_sql.append(sql)
        return self._row

    async def fetchall(self, sql, *params):
        self.fetchall_sql.append(sql)
        return []

    async def execute(self, sql, *params):
        return 1


def _sweep_sql(monkeypatch, dialect: str) -> str:
    import asyncio

    import mnemos.persistence.admin_lifecycle as al

    ops = _RecordingOps(dialect)
    monkeypatch.setattr(al, "_ops", lambda tx: ops)
    asyncio.run(
        al.AdminLifecycleRepository().sweep_for_archival(
            object(),
            namespace="ns",
            archive_after_days=30,
            batch_size=5,
        )
    )
    return ops.fetchall_sql[0]


def test_sweep_claim_puts_the_row_limit_before_the_lock_on_mysql(monkeypatch):
    sql = _sweep_sql(monkeypatch, "mysql")
    assert sql.endswith("LIMIT ? FOR UPDATE SKIP LOCKED"), sql


def test_sweep_claim_skips_locked_rows_on_postgres(monkeypatch):
    sql = _sweep_sql(monkeypatch, "postgres")
    assert sql.endswith("LIMIT ? FOR UPDATE SKIP LOCKED"), sql


def test_sweep_claim_takes_no_lock_clause_on_sqlite_oracle_and_db2(monkeypatch):
    for dialect in ("sqlite", "oracle", "db2"):
        sql = _sweep_sql(monkeypatch, dialect)
        assert "FOR UPDATE" not in sql, (dialect, sql)


@pytest.mark.asyncio
async def test_archive_memory_locks_the_row_before_reading_it_on_postgres():
    pytest.importorskip("zstandard", reason="archive compression requires zstandard")

    from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository

    conn = _FakeConn(fetchrow_result=None)
    with pytest.raises(ValueError):
        await AdminLifecycleRepository().archive_memory(_FakePostgresTx(conn), "mem-1", "archiver")

    select_sql, _params = conn.fetchrow_calls[0]
    assert select_sql.rstrip().endswith("FOR UPDATE"), select_sql


@pytest.mark.asyncio
async def test_restore_uses_no_of_clause_on_the_mysql_family(monkeypatch):
    import mnemos.persistence.admin_lifecycle as al

    ops = _RecordingOps("mysql", row=None)
    monkeypatch.setattr(al, "_ops", lambda tx: ops)
    with pytest.raises(Exception):
        await al.AdminLifecycleRepository().restore_memory(object(), "mem-1", "restorer")

    # No live row to lock: restore stops at the locking read instead of
    # running the join against a row that is not there.
    assert len(ops.fetchone_sql) == 1, ops.fetchone_sql
    assert ops.fetchone_sql[0].endswith("FOR UPDATE") and "FROM memories" in ops.fetchone_sql[0]
    assert not any("FOR UPDATE OF" in s for s in ops.fetchone_sql), ops.fetchone_sql


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [0, 1])
async def test_mysql_restore_reads_current_payload_and_checks_both_archive_times(monkeypatch, deleted):
    import mnemos.persistence.admin_lifecycle as al
    from mnemos.core import config

    row = {"id": "m", "archived_at": "live time", "archive_stamp": "archive time", "compression_algo": "zstd"}
    writes = []

    class ArchiveOps(_RecordingOps):
        async def fetchone(self, sql, *params):
            await super().fetchone(sql, *params)
            return {**row, "compressed_content": "current" if sql.endswith(" FOR UPDATE") else "previous"}

        async def execute(self, sql, *params):
            writes.append((sql, params))
            return deleted if sql.startswith("DELETE") else 1

    ops = ArchiveOps("mysql")
    monkeypatch.setattr(al, "_ops", lambda tx: ops)
    monkeypatch.setattr(al, "_decompress_payload", lambda payload: {"memory": {"content": payload}})
    monkeypatch.setattr(config, "audit_chain_enabled_flag", lambda: False)
    repo = al.AdminLifecycleRepository()
    await repo.fetch_memory_archive_state(None, "m")
    if deleted:
        await repo.restore_memory(None, "m", "root")
    else:
        with pytest.raises(RuntimeError, match="changed during restore"):
            await repo.restore_memory(None, "m", "root")
    assert all(sql.endswith(" FOR UPDATE") for sql in ops.fetchone_sql)
    assert "JOIN memory_archive" in ops.fetchone_sql[-1]
    assert writes[0][1][0] == "current" and writes[0][1][-1] == "live time"
    assert writes[1] == ("DELETE FROM memory_archive WHERE id = ? AND archived_at = ?", ("m", "archive time"))
