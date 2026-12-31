"""Per-memory consolidation audit contract across every shipped engine.

The consolidation phase (item 11c) rewrites ``permission_mode`` and stamps
``metadata.pre_consolidate_permission_mode`` on every non-canonical cluster
member. When ``MNEMOS_AUDIT_CHAIN`` is on, the runner must write ONE audit
``update`` entry per changed memory, inside the same transaction. That
contract only holds when each engine's ``phase_consolidate`` returns the
changed memories in ``MorpheusConsolidationResult.changed_memories`` — an
engine that returns an empty tuple writes no audit entries even though it
consolidated memories.

Each arm runs only when its engine's DSN environment variable points at a
live server:

* ``postgres`` — ``MNEMOS_TEST_POSTGRES_DSN`` (or ``MNEMOS_TEST_DB``)
* ``mysql``    — ``MNEMOS_TEST_MYSQL_DSN`` (or ``MNEMOS_TEST_MYSQL``)
* ``mariadb``  — ``MNEMOS_TEST_MARIADB_DSN`` (or ``MNEMOS_TEST_MARIADB``)
* ``oracle``   — ``MNEMOS_TEST_ORACLE_DSN``
* ``db2``      — ``MNEMOS_TEST_DB2_DSN``

An arm whose variable is unset skips with a reason naming the variable, so
nothing silently passes. The driver-free fake suite in
``tests/test_morpheus_consolidation_audit_contract.py`` covers the same
contract without a server, and the SQLite reference arm there always runs.

The live assertion is the repository contract: after a consolidation that
changes memories, ``changed_memories`` is populated with one entry per
changed memory (id, content, category, subcategory, metadata). The runner's
audit-write path is exercised end to end by the SQLite arm; the live arms
pin the engine-side data the runner consumes.

Rerunnability on shared live databases (Oracle, Db2 and any other engine
without per-test database teardown) is part of the contract: every seeded
memory id carries a per-test uuid suffix, the expected id set is computed
from the same names, and the finally block deletes exactly the rows the
test created by exact id through engine-direct SQL statements, keyed by
those ids. Every statement is dialect-correct per engine — the Db2 native
cursor (the Db2 arm opens ``Db2BackendNative``) rejects Oracle ``:name``
binds outright, so the Db2 arm emits Db2-native ``?`` positional binds
with ``FETCH FIRST ... ROWS ONLY`` caps, Oracle keeps ``:name`` binds,
MySQL/MariaDB use ``%s``, and Postgres uses ``$n`` — matching the
``?``-style statement helper in
``tests/persistence/test_retention_engines_contract.py`` rather than
hand-inventing syntax. The cleanup removes the six seeded memory ids and the
morpheus_runs row, plus any per-run rows the run path writes in the tables
each engine actually ships for them (``morpheus_run_leases`` on
mysql/mariadb/oracle/db2/sqlite; ``morpheus_extract_run_memories`` keyed by
run id; the mysql/mariadb claim gate is a single shared row, not a per-run
table, so it is never touched). The audit chain is append-only and is
left alone. Each cleanup ends by counting the leftovers for the exact ids
it deleted and asserts zero; a non-zero count fails the test on every
engine. A one-time bounded legacy purge at fixture setup deletes rows from
earlier failed runs whose ids match the exact test-created shapes. The
dedicated twice-in-a-row regression test below pins the rerun property
explicitly. Each live test prints its post-cleanup leftover count so a run
summary can confirm it is zero.
"""

from __future__ import annotations

import os
import re
import sys
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit

import pytest
import pytest_asyncio

from mnemos.persistence.base import MorpheusConsolidationMemory
from mnemos.persistence.oracle import _in_placeholders


ENGINES = ("postgres", "mysql", "mariadb", "oracle", "db2")

# Module-level flag to ensure legacy purge runs once per engine.
_legacy_purge_done: set[str] = set()


# The fixed part of a seeded memory id. The per-test uuid suffix keeps two
# runs of this module — and two suites sharing one live database — apart.
ID_PREFIX = "mnemos-consol-audit"

# Regex patterns for legacy purge (older fixed ids from earlier failed runs).
LEGACY_MEMORY_ID_RE = re.compile(
    rf"^{re.escape(ID_PREFIX)}-(postgres|mysql|mariadb|oracle|db2|sqlite)-(alice|bob)-[0-2]-[0-9a-f]{{12}}$"
)
LEGACY_RUN_ID_RE = re.compile(r"^(postgres|mysql|mariadb|oracle|db2|sqlite)-(alice|bob)-[0-2]$")

# Legacy run ids are at most 29 characters; memory ids at most 58. Oracle
# and Db2 columns are VARCHAR2(36) / VARCHAR(36)-class, so the legacy
# shapes always fit; the bound only keeps the regex from matching a
# production id that merely shares the prefix.
_LEGACY_ID_MAX_LEN = 64


def _matches_legacy_shape(memory_id: str) -> bool:
    """Whether ``memory_id`` matches the exact legacy test-created shape."""
    return len(memory_id) <= _LEGACY_ID_MAX_LEN and bool(LEGACY_MEMORY_ID_RE.match(memory_id))


def _matches_legacy_run(run_id: str) -> bool:
    """Whether ``run_id`` matches the exact legacy fixed-run-id shape."""
    return len(run_id) <= _LEGACY_ID_MAX_LEN and bool(LEGACY_RUN_ID_RE.match(run_id))


def _dsn(engine: str) -> str | None:
    """The configured DSN for ``engine``, or ``None``."""
    primary = os.environ.get(f"MNEMOS_TEST_{engine.upper()}_DSN")
    if primary:
        return primary
    if engine == "postgres":
        return os.environ.get("MNEMOS_TEST_DB")
    legacy = os.environ.get(f"MNEMOS_TEST_{engine.upper()}")
    return legacy or None


# ---------------------------------------------------------------------------
# Per-engine SQL surface for the test-created rows.
#
# The rows this module can create are exactly: the six seeded ``memories``
# rows, the ``morpheus_runs`` row (``begin_run``), and any per-run rows the
# run path writes in the tables the engine actually ships:
# ``morpheus_run_leases`` (mysql/mariadb/oracle/db2/sqlite) and
# ``morpheus_extract_run_memories`` (all six engines, keyed by run id). The
# mysql/mariadb claim gate is a single shared row (``gate_id``), not a
# per-run table, so the test never deletes from it. ``memory_versions`` /
# ``memory_branches`` are listed too even though consolidation never writes
# them, so a future phase that does is cleaned the same way. The audit
# chain is append-only and deliberately absent: cleanup never touches audit
# entries.
# ---------------------------------------------------------------------------

# Bounded candidate scan: the LIKE prefix is only a scan accelerator, the
# Python regex below is the actual filter (ids are matched by exact shape,
# never by LIKE on user data at delete time). Each engine gets its own
# bounded form because the row-limit syntax differs: Postgres/MySQL/MariaDB
# use LIMIT, Oracle uses ROWNUM (which must sit inside the same WHERE, not
# as a second clause), Db2 uses FETCH FIRST.
_CANDIDATE_SCAN_SQL = {
    "postgres": "SELECT id FROM memories WHERE id LIKE '{prefix}%' LIMIT 500",
    "mysql": "SELECT id FROM memories WHERE id LIKE '{prefix}%' LIMIT 500",
    "mariadb": "SELECT id FROM memories WHERE id LIKE '{prefix}%' LIMIT 500",
    "oracle": "SELECT id FROM memories WHERE id LIKE '{prefix}%' AND ROWNUM <= 500",
    "db2": "SELECT id FROM memories WHERE id LIKE '{prefix}%' FETCH FIRST 500 ROWS ONLY",
}

# The legacy fixed run id shapes predate the uuid suffix; scan bounded.
_CANDIDATE_RUN_SCAN_SQL = {
    "postgres": "SELECT id FROM morpheus_runs LIMIT 500",
    "mysql": "SELECT id FROM morpheus_runs LIMIT 500",
    "mariadb": "SELECT id FROM morpheus_runs LIMIT 500",
    "oracle": "SELECT id FROM morpheus_runs WHERE ROWNUM <= 500",
    "db2": "SELECT id FROM morpheus_runs FETCH FIRST 500 ROWS ONLY",
}


async def _select_ids(engine: str, tx: Any, sql: str) -> list[str]:
    """Run a bounded id-select and return the first column as strings."""
    from mnemos.persistence.oracle_helpers import _call

    if engine == "postgres":
        rows = await tx.conn.fetch(sql)
        return [str(row["id"]) for row in rows]
    if engine in ("mysql", "mariadb"):
        cursor = await tx.conn.cursor()
        try:
            await cursor.execute(sql)
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        return [str(row[0]) for row in rows or []]
    # Oracle and Db2: cursor via the engine's connection resolver.
    conn = _conn_from_tx_for(tx, engine)
    cursor = await _call(conn.cursor)
    try:
        await cursor.execute(sql)
        rows = await cursor.fetchall()
    finally:
        await _call(cursor.close)
    return [str(row[0]) for row in rows or []]


def _conn_from_tx_for(tx: Any, engine: str) -> Any:
    """Resolve the driver connection behind ``tx`` for oracle/db2."""
    if engine == "oracle":
        from mnemos.persistence.oracle_helpers import _conn_from_tx

        return _conn_from_tx(tx)
    from mnemos.persistence.db2 import _conn_from_tx as _db2_conn_from_tx

    return _db2_conn_from_tx(tx)


async def _delete_ids(
    engine: str,
    tx: Any,
    *,
    table: str,
    column: str,
    ids: list[str],
) -> None:
    """DELETE FROM ``table`` WHERE ``column`` IN (exact ids), bound safely.

    One statement per table; placeholders are built per engine dialect and
    every id travels as a bind parameter — never interpolated into SQL.
    """
    from mnemos.persistence.oracle_helpers import _call

    if not ids:
        return
    if engine == "postgres":
        placeholders = ",".join(f"${i + 1}" for i in range(len(ids)))
        await tx.conn.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", *ids)
        return
    if engine in ("mysql", "mariadb"):
        placeholders = ",".join(["%s"] * len(ids))
        cursor = await tx.conn.cursor()
        try:
            await cursor.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", tuple(ids))
        finally:
            await cursor.close()
        return
    if engine == "oracle":
        placeholders, params = _in_placeholders(ids, f"{column[:4]}")
        conn = _conn_from_tx_for(tx, engine)
        cursor = await _call(conn.cursor)
        try:
            await cursor.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", params)
        finally:
            await _call(cursor.close)
        return
    if engine == "db2":
        # Db2-native SQL only: the native cursor (Db2BackendNative) rejects
        # Oracle ``:name`` binds, so emit ``?`` positional binds and a tuple
        # of values, the same ``?`` spelling the retention contract's
        # statement helper uses for the Db2 arm.
        placeholders = ",".join(["?"] * len(ids))
        conn = _conn_from_tx_for(tx, engine)
        cursor = await _call(conn.cursor)
        try:
            await cursor.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", tuple(ids))
        finally:
            await _call(cursor.close)
        return
    raise AssertionError(f"unknown engine {engine}")


async def _delete_where(
    engine: str,
    tx: Any,
    sql: str,
    params: Any = None,
) -> None:
    """Run one engine-dialect statement with bound parameters."""
    from mnemos.persistence.oracle_helpers import _call

    if engine == "postgres":
        await tx.conn.execute(sql, params)
        return
    if engine in ("mysql", "mariadb"):
        cursor = await tx.conn.cursor()
        try:
            await cursor.execute(sql, params)
        finally:
            await cursor.close()
        return
    conn = _conn_from_tx_for(tx, engine)
    cursor = await _call(conn.cursor)
    try:
        await cursor.execute(sql, params)
    finally:
        await _call(cursor.close)


def _per_run_statements(engine: str, run_id: str) -> list[tuple[str, Any]]:
    """The (sql, params) statements that delete per-run rows, in FK order.

    Child rows first so no orphan survives a partial cleanup: the extract
    join table (keyed by run id), the lease row (when the engine ships
    leases), the claim gate (mysql/mariadb only — a single shared row, so
    the run id is only there to make the statement a no-op outside the
    gate-owning engines), then the run row itself. The audit chain is
    append-only and deliberately absent.
    """
    statements: list[tuple[str, Any]] = []
    if engine == "postgres":
        statements.append(
            (
                "DELETE FROM morpheus_extract_run_memories WHERE run_id = $1::uuid",
                run_id,
            )
        )
        statements.append(("DELETE FROM morpheus_runs WHERE id = $1::uuid", run_id))
    elif engine in ("mysql", "mariadb"):
        statements.append(("DELETE FROM morpheus_extract_run_memories WHERE run_id = %s", (run_id,)))
        statements.append(("DELETE FROM morpheus_run_leases WHERE run_id = %s", (run_id,)))
        # The claim gate is a single shared row (gate_id), not a per-run
        # table: there is no run_id column to delete by, and the test never
        # claims through the queue, so there is nothing to remove there.
        statements.append(("DELETE FROM morpheus_runs WHERE id = %s", (run_id,)))
    elif engine == "oracle":
        statements.append(("DELETE FROM morpheus_extract_run_memories WHERE run_id = :rid", {"rid": run_id}))
        statements.append(("DELETE FROM morpheus_run_leases WHERE run_id = :rid", {"rid": run_id}))
        statements.append(("DELETE FROM morpheus_runs WHERE id = :rid", {"rid": run_id}))
    elif engine == "db2":
        # Db2-native SQL only: the native cursor rejects Oracle ``:name``
        # binds, so every statement here uses ``?`` positional binds.
        statements.append(("DELETE FROM morpheus_extract_run_memories WHERE run_id = ?", (run_id,)))
        statements.append(("DELETE FROM morpheus_run_leases WHERE run_id = ?", (run_id,)))
        statements.append(("DELETE FROM morpheus_runs WHERE id = ?", (run_id,)))
    else:
        raise AssertionError(f"unknown engine {engine}")
    return statements


async def _delete_memories_for_run(
    engine: str,
    tx: Any,
    memory_ids: list[str],
) -> None:
    """Delete the memories rows by exact id, children first."""
    for table, column in (
        ("memory_branches", "memory_id"),
        ("memory_versions", "memory_id"),
        ("morpheus_extract_failures", "memory_id"),
        ("memories", "id"),
    ):
        await _delete_ids(engine, tx, table=table, column=column, ids=memory_ids)


async def _count_ids(
    engine: str,
    tx: Any,
    table: str,
    column: str,
    ids: list[str],
) -> int:
    """SELECT COUNT(*) for the exact ids in ``table.column``.

    Every engine branch builds its own statement and parameters, so the
    placeholder style and the bind shape always agree: Postgres ``$n``
    with positional values, MySQL/MariaDB ``%s`` with a positional
    tuple, Db2 ``?`` with a positional tuple, Oracle ``:name`` with the
    matching named dict. No branch shares another engine's bind shape.
    """
    if not ids:
        return 0
    if engine == "postgres":
        placeholders = ",".join(f"${i + 1}" for i in range(len(ids)))
        sql = f"SELECT COUNT(*) FROM {table} WHERE {column} IN ({placeholders})"
        return int(await tx.conn.fetchval(sql, *ids))
    if engine in ("mysql", "mariadb"):
        placeholders = ",".join(["%s"] * len(ids))
        sql = f"SELECT COUNT(*) FROM {table} WHERE {column} IN ({placeholders})"
        cursor = await tx.conn.cursor()
        try:
            await cursor.execute(sql, tuple(ids))
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return int(row[0])
    from mnemos.persistence.oracle_helpers import _call

    conn = _conn_from_tx_for(tx, engine)
    cursor = await _call(conn.cursor)
    try:
        if engine == "db2":
            # Db2-native ``?`` positional binds; values travel as a tuple.
            placeholders = ",".join(["?"] * len(ids))
            sql = f"SELECT COUNT(*) FROM {table} WHERE {column} IN ({placeholders})"
            await cursor.execute(sql, tuple(ids))
        else:
            # Oracle named binds. The placeholders ``:id0, :id1, ...`` are
            # generated from ``range(len(ids))`` — never from the id values
            # themselves — and the bind dict maps each placeholder name to
            # its value. This is the same shape the Oracle repository code
            # uses (``_in_placeholders`` in mnemos/persistence/oracle.py),
            # spelled out here so the count path needs no helper.
            placeholders = ",".join(f":id{i}" for i in range(len(ids)))
            params = {f"id{i}": value for i, value in enumerate(ids)}
            sql = f"SELECT COUNT(*) FROM {table} WHERE {column} IN ({placeholders})"
            await cursor.execute(sql, params)
        row = await cursor.fetchone()
    finally:
        await _call(cursor.close)
    return int(row[0])


async def _verify_no_leftovers(
    backend: Any,
    engine: str,
    memory_ids: list[str],
    run_id: str,
) -> int:
    """Assert zero rows remain for the exact ids just deleted.

    This is the task's verification step: after cleanup, count the rows for
    the exact ids on the engine and require zero. The count covers the
    memories rows and the run row; the per-run tables carry no id this
    test can invent (leases and extract rows are keyed by the run id, and
    the run row is gone once deleted). A non-zero count means the cleanup
    failed to remove what it created, which fails the test loudly instead
    of silently polluting the shared database. Returns the total leftover
    count for the caller's summary.
    """
    total = 0
    async with backend.transactional() as tx:
        total += await _count_ids(engine, tx, "memories", "id", memory_ids)
        if run_id:
            total += await _count_ids(engine, tx, "morpheus_runs", "id", [run_id])
    if total:
        raise AssertionError(
            f"cleanup on {engine} left {total} rows behind for the exact "
            f"ids it deleted (memory ids {memory_ids}, run id {run_id})"
        )
    return total


async def _legacy_purge(backend: Any, engine: str) -> None:
    """One-time bounded purge of rows left by earlier failed runs.

    Deletes only ids matching the exact legacy test-created shapes:
    ``mnemos-consol-audit-<engine>-<owner>-<index>-<uuid12>`` memory ids
    and the older fixed run ids ``<engine>-<owner>-<index>``. Candidate
    scans are bounded (500 rows); the Python regex is the actual filter,
    and every DELETE travels by exact id with bind parameters — never by
    LIKE on user data. Children first, then memories, then the runs.
    """
    memory_scan = _CANDIDATE_SCAN_SQL[engine].format(prefix=ID_PREFIX)
    run_scan = _CANDIDATE_RUN_SCAN_SQL[engine]

    legacy_memory_ids: list[str] = []
    legacy_run_ids: list[str] = []
    async with backend.transactional() as tx:
        for row_id in await _select_ids(engine, tx, memory_scan):
            if _matches_legacy_shape(row_id):
                legacy_memory_ids.append(row_id)
        for row_id in await _select_ids(engine, tx, run_scan):
            if _matches_legacy_run(row_id):
                legacy_run_ids.append(row_id)

    if not legacy_memory_ids and not legacy_run_ids:
        return

    async with backend.transactional() as tx:
        # Per-run rows first (children of the run), then memories, then runs.
        for run_id in legacy_run_ids:
            for sql, params in _per_run_statements(engine, run_id):
                await _delete_where(engine, tx, sql, params)
        await _delete_memories_for_run(engine, tx, legacy_memory_ids)


def _settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=3, db2_dialect="compat"))


async def _open_backend(engine: str, dsn: str):
    """Open a disposable backend for ``engine`` against ``dsn``."""
    from urllib.parse import urlsplit, urlunsplit

    settings = _settings()
    if engine == "postgres":
        import asyncpg
        from mnemos.persistence.postgres import PostgresBackend

        name = "mnemos_consol_audit_" + uuid.uuid4().hex[:16]
        admin = await asyncpg.connect(dsn)
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
            target = urlunsplit(urlsplit(dsn)._replace(path="/" + name))
            pool = await asyncpg.create_pool(target, min_size=1, max_size=2)
        except Exception:
            await admin.close()
            raise
        backend = PostgresBackend(pool, settings)
        await backend.open()
        backend._consol_audit_db = name  # type: ignore[attr-defined]
        return backend
    if engine in ("mysql", "mariadb"):
        import aiomysql
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        parsed = urlsplit(dsn)
        name = "mnemos_consol_audit_" + uuid.uuid4().hex[:16]
        admin = await aiomysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=parsed.username,
            password=parsed.password or "",
            autocommit=True,
        )
        try:
            async with admin.cursor() as cursor:
                await cursor.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        finally:
            admin.close()
        factory, cls = (create_mysql_pool, MysqlBackend) if engine == "mysql" else (create_mariadb_pool, MariadbBackend)
        pool = await factory(urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=2, settings=settings)
        backend = cls(pool, settings)
        await backend.open()
        backend._consol_audit_db = name  # type: ignore[attr-defined]
        return backend
    if engine == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

        from tests.persistence._embedding_dim import live_settings

        pool = await create_oracle_pool(dsn, min_size=1, max_size=2, settings=settings)
        # Oracle has no scratch database: the schema is shared, so the
        # settings mirror the width its column already has.
        settings = await live_settings("oracle", pool, db2_dialect="compat")
        backend = OracleBackend(pool, settings)
        await backend.open()
        return backend
    if engine == "db2":
        from mnemos.persistence.db2 import Db2BackendNative, create_db2_native_pool

        from tests.persistence._embedding_dim import live_settings

        pool = await create_db2_native_pool(dsn, min_size=1, max_size=2)
        settings = await live_settings("db2", pool, db2_dialect="compat")
        backend = Db2BackendNative(pool, settings)
        await backend.open()
        return backend
    raise AssertionError(f"unknown engine {engine}")


async def _close_backend(backend: Any) -> None:
    await backend.close()
    db = getattr(backend, "_consol_audit_db", None)
    if not db:
        return
    engine = getattr(backend, "_consol_audit_engine", None)
    if engine == "postgres":
        import asyncpg

        dsn = _dsn("postgres")
        if dsn:
            admin = await asyncpg.connect(urlsplit(dsn)._replace(path="/postgres").geturl())
            try:
                await admin.execute(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE)')
            finally:
                await admin.close()
    elif engine in ("mysql", "mariadb"):
        import aiomysql

        dsn = _dsn(engine)
        if dsn:
            parsed = urlsplit(dsn)
            admin = await aiomysql.connect(
                host=parsed.hostname,
                port=parsed.port or 3306,
                user=parsed.username,
                password=parsed.password or "",
                autocommit=True,
            )
            try:
                async with admin.cursor() as cursor:
                    await cursor.execute(f"DROP DATABASE IF EXISTS `{db}`")
            finally:
                admin.close()


async def _seed_memory(backend: Any, tx: Any, *, memory_id: str, owner_id: str) -> None:
    """Insert one eligible memory row directly through the memory repository."""
    await backend.memories.insert_memory(
        tx,
        memory_id=memory_id,
        content=f"content for {memory_id}",
        category="facts",
        subcategory=None,
        metadata_json="{}",
        quality_rating=50,
        owner_id=owner_id,
        namespace="shared",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=datetime.now(timezone.utc),
        updated=datetime.now(timezone.utc),
    )


def _member_ids(engine: str, suffix: str) -> list[str]:
    """The six seeded memory ids for one scenario, in seed order."""
    return [f"{ID_PREFIX}-{engine}-{owner}-{index}-{suffix}" for owner in ("alice", "bob") for index in range(3)]


async def _run_one_consolidation(engine: str, backend: Any, suffix: str) -> tuple[list[str], str]:
    """Seed one scenario and assert the consolidation contract for it.

    Every seeded memory id is derived from ``suffix`` and the expected id
    set is computed from the same names, so the assertion never depends on
    what a previous run left behind. Returns ``(member_ids, run_id)`` so
    the caller can clean up exactly what this scenario created.
    """
    member_ids = _member_ids(engine, suffix)
    for owner in ("alice", "bob"):
        for index in range(3):
            mid = f"{ID_PREFIX}-{engine}-{owner}-{index}-{suffix}"
            async with backend.transactional() as tx:
                await _seed_memory(backend, tx, memory_id=mid, owner_id=owner)
    async with backend.transactional() as tx:
        run_id = await backend.morpheus.begin_run(
            tx,
            triggered_by="api",
            window_hours=24,
            cluster_min_size=3,
            config={"clusters": [{"cluster_id": 0, "member_memory_ids": member_ids}]},
            namespace=None,
        )
    async with backend.transactional() as tx:
        result = await backend.morpheus.phase_consolidate(tx, run_id=run_id, consolidated_permission_mode=400)
    assert result is not None
    assert result.memories_consolidated == 4
    assert result.clusters_consolidated == 2
    changed_ids = {mem.id for mem in result.changed_memories}
    # The canonical member of each owner partition is never consolidated, so
    # the changed set is the four non-canonical members: index 1 and 2 of
    # each owner. The id shape is <prefix>-<engine>-<owner>-<index>-<suffix>,
    # so filter on the index field, not on the (suffix-bearing) tail.
    expected = {mid for mid in member_ids if mid.split("-")[-2] in ("1", "2")}
    assert changed_ids == expected
    for mem in result.changed_memories:
        assert isinstance(mem, MorpheusConsolidationMemory)
        assert mem.id in expected
        assert mem.content == f"content for {mem.id}"
        assert mem.category == "facts"
    return member_ids, run_id


async def _cleanup_scenario(backend: Any, engine: str, member_ids: list[str], run_id: str) -> None:
    """Delete exactly the rows this scenario created, before the backend closes.

    Consolidation rewrites the member rows (permission_mode, consolidated_into,
    morpheus_run_id stamps), and those stamped rows are outside the normal
    delete path — ``delete_memory`` with a visibility filter does not remove
    them. The cleanup therefore uses engine-direct SQL DELETE statements keyed
    by exact id, never by LIKE on user data.

    Delete order: per-run child rows first (extract join table, lease, claim
    gate — each only on the engines that ship it), then the memories rows
    (branches, versions, extract-failure rows, the memories themselves),
    then the run row. The audit chain is append-only and is left alone.
    """
    async with backend.transactional() as tx:
        # Per-run rows first, keyed by the run id, in FK order.
        for sql, params in _per_run_statements(engine, run_id):
            await _delete_where(engine, tx, sql, params)
        # Then the memories rows, children first.
        await _delete_memories_for_run(engine, tx, member_ids)


async def _cleanup_with_report(
    backend: Any,
    engine: str,
    member_ids: list[str],
    run_id: str,
) -> int:
    """Run :func:`_cleanup_scenario`, then verify zero leftover rows.

    The verification step is the task's own requirement: after cleanup,
    count the rows for the exact ids and require zero. A cleanup or count
    failure fails the test on every engine — the assertion that caught the
    pollution is the contract, and a cleanup that cannot prove it removed
    what it created has not earned trust. Returns the leftover count
    (always zero on success) for the run summary.
    """
    await _cleanup_scenario(backend, engine, member_ids, run_id)
    return await _verify_no_leftovers(backend, engine, member_ids, run_id)


@pytest_asyncio.fixture
async def live_backend_with_purge(request: pytest.FixtureRequest):
    """Open a backend and run the one-time legacy purge for the engine.

    This fixture ensures the bounded legacy purge runs exactly once per engine
    before any live test executes, cleaning up rows from earlier failed runs.
    """
    engine = request.param
    dsn = _dsn(engine)
    if not dsn:
        pytest.skip(f"set {f'MNEMOS_TEST_{engine.upper()}_DSN'} for live {engine} consolidation-audit tests")

    backend = await _open_backend(engine, dsn)
    backend._consol_audit_engine = engine  # type: ignore[attr-defined]

    # Run legacy purge once per engine.
    if engine not in _legacy_purge_done:
        await _legacy_purge(backend, engine)
        _legacy_purge_done.add(engine)

    yield backend

    await _close_backend(backend)


@pytest.mark.asyncio
@pytest.mark.parametrize("live_backend_with_purge", ENGINES, indirect=True)
async def test_consolidation_populates_changed_memories_per_engine(live_backend_with_purge: Any) -> None:
    """Each engine's consolidation yields one changed memory per consolidated row.

    Two owner partitions of 3 members each, ``cluster_min_size=3``: the
    isolation layer keeps each owner partition whole, so 2 of 3 members per
    partition are consolidated (the canonical is never consolidated). The
    engine must return exactly those 4 changed memories, each carrying the
    post-change content/category/subcategory/metadata the runner needs to
    write its per-memory audit entry.
    """
    engine = live_backend_with_purge._consol_audit_engine
    member_ids: list[str] = []
    run_id = ""
    leftover = 0
    try:
        member_ids, run_id = await _run_one_consolidation(engine, live_backend_with_purge, suffix=uuid.uuid4().hex[:12])
    finally:
        if run_id or member_ids:
            leftover = await _cleanup_with_report(live_backend_with_purge, engine, member_ids, run_id)
    print(f"[consolidation-audit] {engine}: post-cleanup leftover rows = {leftover}", file=sys.stderr)
    assert leftover == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("live_backend_with_purge", ENGINES, indirect=True)
async def test_consolidation_rerunnable_twice_in_a_row(live_backend_with_purge: Any) -> None:
    """The same scenario twice on the same live database must pass both times.

    This is the regression for the fixed-id leak: with shared ids the second
    run saw the first run's ``consolidated_into``/``morpheus_run_id`` stamps
    and the eligibility predicate excluded every member, so the consolidation
    reported 0 changed memories. Unique per-test ids make the contract hold
    on every run, and this test pins that by running two independent
    scenarios back to back against one open backend.
    """
    engine = live_backend_with_purge._consol_audit_engine
    pending: list[tuple[list[str], str]] = []
    leftover = 0
    try:
        for _ in range(2):
            member_ids, run_id = await _run_one_consolidation(
                engine, live_backend_with_purge, suffix=uuid.uuid4().hex[:12]
            )
            pending.append((member_ids, run_id))
    finally:
        for member_ids, run_id in pending:
            leftover += await _cleanup_with_report(live_backend_with_purge, engine, member_ids, run_id)
    print(
        f"[consolidation-audit] {engine}: post-cleanup leftover rows = {leftover} (two scenarios)",
        file=sys.stderr,
    )
    assert leftover == 0
