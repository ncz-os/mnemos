"""Chain-on consolidation audit contract across every shipped engine.

With MNEMOS_AUDIT_CHAIN=on the MORPHEUS consolidation phase writes ONE audit update
entry per changed memory: count equals the changed-id set, op=="update",
writer_id=="morpheus_runner", 16-byte entry_id/memory_id keys, 64-byte signature,
prev-chain continuity across a second consolidation, no memory content in an entry.

Regression cases asserted gone: Db2 native :name bind rejection, Db2 compat ROWNUM
(SQL0206N), MariaDB 1146 missing table. Mode semantics: on=blobest-effort+one warning;
required=full rollback. Each live arm runs when its DSN env var is set. Cleanup is
registered BEFORE seeding; the audit chain is never touched.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest
import pytest_asyncio

from tests.persistence._embedding_dim import DIM_ENV, live_settings, provisioned_embedding_width

ENGINES = ("postgres", "mysql", "mariadb", "oracle", "db2_compat", "db2_native")
ID_PREFIX = "mnemos-chain-audit"
WRITER_ID = "morpheus_runner"


def _dsn(engine: str) -> str | None:
    """The configured DSN for ``engine``, or ``None``.

    The Db2 dialect arms (``db2_compat`` / ``db2_native``) share ONE
    ``MNEMOS_TEST_DB2_DSN`` — the engine id up to the first underscore —
    exactly as the existing consolidation-audit contract test does; the arm
    name picks the dialect, not the variable. Looking up the full arm id
    (``MNEMOS_TEST_DB2_COMPAT_DSN`` / ``MNEMOS_TEST_DB2_NATIVE_DSN``) finds
    nothing on any rig, so both arms skipped everywhere.
    """
    base = engine.split("_")[0]
    primary = os.environ.get(f"MNEMOS_TEST_{base.upper()}_DSN")
    if primary:
        return primary
    if engine == "postgres":
        return os.environ.get("MNEMOS_TEST_DB")
    return os.environ.get(f"MNEMOS_TEST_{base.upper()}") or None


def _settings(dialect: str = "compat") -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=3, db2_dialect=dialect))


def _db2_dialect_for(engine: str) -> str:
    """The dialect for one Db2 arm.

    The live rig configures ONE ``MNEMOS_TEST_DB2_DSN`` for both Db2 dialects;
    the arm names the dialect (``db2_compat`` / ``db2_native``), and the
    settings the backend builders read carry the same value. Unknown values
    fall back to ``compat``, the same way the production builder falls back.
    """
    dialect = engine.removeprefix("db2_").lower()
    return dialect if dialect in ("compat", "native") else "compat"


def _mysql_admin_kwargs(dsn: str) -> dict[str, Any]:
    """The admin-connection kwargs for a ``mysql://``/``mariadb://`` DSN.

    Built through the same DSN parser the production pool factory uses
    (:func:`mnemos.persistence.mysql._parse_mysql_dsn`), so the scratch-database
    admin connection and the pool always agree on host, port, user and password.
    The fixture previously hand-parsed the DSN and ignored the configured
    host/port, which sent every MySQL-family arm to 127.0.0.1:3306.
    """
    from mnemos.persistence.mysql import _parse_mysql_dsn

    kwargs = _parse_mysql_dsn(dsn)
    kwargs.pop("db", None)
    kwargs["autocommit"] = True
    return kwargs


async def _mysql_admin_connect(dsn: str):
    """Open one autocommit admin connection against the DSN's real server."""
    import aiomysql

    return await aiomysql.connect(**_mysql_admin_kwargs(dsn))


async def _open_backend(engine: str, dsn: str):
    """Open a disposable backend; Postgres/MySQL family get a scratch database, Oracle
    and Db2 connect directly (schemas provisioned by ``open()``). Db2 native uses the
    pass-through pool, compat the translating pool."""
    settings = _settings(_db2_dialect_for(engine))
    scratch: str | None = None
    if engine == "postgres":
        import asyncpg
        from mnemos.persistence.postgres import PostgresBackend

        scratch = "mnemos_chain_audit_" + uuid.uuid4().hex[:16]
        admin = await asyncpg.connect(dsn)
        try:
            await admin.execute(f'CREATE DATABASE "{scratch}"')
            pool = await asyncpg.create_pool(
                urlunsplit(urlsplit(dsn)._replace(path="/" + scratch)), min_size=1, max_size=2
            )
        except Exception:
            await admin.close()
            raise
        backend = PostgresBackend(pool, settings)
        await backend.open()
    elif engine in ("mysql", "mariadb"):
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        parsed = urlsplit(dsn)
        scratch = "mnemos_chain_audit_" + uuid.uuid4().hex[:16]
        admin = await _mysql_admin_connect(dsn)
        try:
            async with admin.cursor() as cur:
                await cur.execute(f"CREATE DATABASE `{scratch}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        finally:
            admin.close()
        factory, cls = (create_mysql_pool, MysqlBackend) if engine == "mysql" else (create_mariadb_pool, MariadbBackend)
        backend = cls(
            await factory(urlunsplit(parsed._replace(path="/" + scratch)), min_size=1, max_size=2, settings=settings),
            settings,
        )
        await backend.open()
    elif engine == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

        pool = await create_oracle_pool(dsn, min_size=1, max_size=2, settings=settings)
        # Oracle has no scratch database: the schema is shared, so the
        # settings mirror the width its column already has.
        settings = await live_settings("oracle", pool, db2_dialect=settings.database.db2_dialect)
        backend = OracleBackend(pool, settings)
        await backend.open()
    elif engine.startswith("db2"):
        from mnemos.persistence.db2 import Db2Backend, Db2BackendNative, create_db2_native_pool, create_db2_pool

        pool = await (
            create_db2_native_pool(dsn, min_size=1, max_size=2)
            if engine == "db2_native"
            else create_db2_pool(dsn, min_size=1, max_size=2)
        )
        settings = await live_settings("db2", pool, db2_dialect=settings.database.db2_dialect)
        backend = Db2BackendNative(pool, settings) if engine == "db2_native" else Db2Backend(pool, settings)
        await backend.open()
    else:
        raise AssertionError(f"unknown engine {engine}")
    backend._chain_audit_db = scratch  # type: ignore[attr-defined]
    backend._chain_audit_engine = engine  # type: ignore[attr-defined]
    return backend


async def _close_backend(backend: Any) -> None:
    await backend.close()
    db = getattr(backend, "_chain_audit_db", None)
    if not db:
        return
    engine = getattr(backend, "_chain_audit_engine", None)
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
        dsn = _dsn(engine)
        if dsn:
            admin = await _mysql_admin_connect(dsn)
            try:
                async with admin.cursor() as cur:
                    await cur.execute(f"DROP DATABASE IF EXISTS `{db}`")
            finally:
                admin.close()


# Every read/delete goes through the lifecycle ``_Ops`` surface, which spells each
# engine's placeholder and bind shape: Postgres $n, MySQL/MariaDB %s, Oracle :name,
# Db2 ? (never :name — rejected by the native cursor; never ROWNUM — rejected by the
# Db2 server with SQL0206N). Templates are written with the ? marker and _Ops.sql()
# translates it. Row limiting is NOT translated by _Ops, so bounded scans carry an
# explicit per-dialect clause from _row_limit.


def _row_limit(dialect: str, limit: int) -> str:
    if dialect == "oracle":
        return f" WHERE ROWNUM <= {limit}"
    if dialect == "db2":
        return f" FETCH FIRST {limit} ROWS ONLY"
    return f" LIMIT {limit}"


async def _ops_for(tx: Any) -> Any:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    return _Ops(tx, transaction_dialect(tx))


async def _delete_ids(ops: Any, *, table: str, column: str, ids: list[str]) -> None:
    if not ids:
        return
    await ops.execute(f"DELETE FROM {table} WHERE {column} IN ({','.join('?' for _ in ids)})", *ids)


def _config_contains_prefix(cfg: Any) -> bool:
    """Check if a run config contains the test prefix (handles dict and string)."""
    if isinstance(cfg, dict):
        # Check in clusters member_memory_ids
        for cluster in cfg.get("clusters") or []:
            for memory_id in cluster.get("member_memory_ids") or []:
                if ID_PREFIX in str(memory_id):
                    return True
        return False
    else:
        # String config - simple substring check
        return ID_PREFIX in str(cfg)


async def _select_run_configs(ops: Any, limit: int = 500) -> list[tuple[str, Any]]:
    rows = await ops.fetchall(f"SELECT id, config FROM morpheus_runs{_row_limit(ops.dialect, limit)}")
    # Return config as-is (may be dict on Oracle, string on other engines)
    return [(str(r["id"]), r["config"]) for r in rows]


async def _count_ids(ops: Any, table: str, column: str, ids: list[str]) -> int:
    if not ids:
        return 0
    row = await ops.fetchone(
        f"SELECT COUNT(*) AS n FROM {table} WHERE {column} IN ({','.join('?' for _ in ids)})", *ids
    )
    return int(next(iter(row.values())) if row else 0)


async def _memory_ids_for_run(backend: Any, run_id: str) -> list[str]:
    if not run_id:
        return []
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        for cid, cfg in await _select_run_configs(ops):
            if cid == run_id:
                # Handle both dict and string configs (Oracle may return dict)
                if isinstance(cfg, dict):
                    config = cfg
                else:
                    try:
                        config = json.loads(cfg) if cfg else {}
                    except (TypeError, ValueError):
                        config = {}
                ids: list[str] = []
                for cluster in config.get("clusters") or []:
                    ids.extend(str(m) for m in cluster.get("member_memory_ids") or [])
                return ids
    return []


async def _purge_runs(backend: Any, run_id: str) -> None:
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        await ops.execute("DELETE FROM morpheus_extract_run_memories WHERE run_id = ?", run_id)
        await ops.execute("DELETE FROM morpheus_run_leases WHERE run_id = ?", run_id)
        await ops.execute("DELETE FROM morpheus_runs WHERE id = ?", run_id)


async def _cleanup_scenario(backend: Any, run_id: str) -> tuple[int, int]:
    """Delete exactly the rows this scenario created.

    Returns ``(test_prefix_leftovers, morpheus_runs_leftovers)``: the counts of
    rows still carrying the test prefix in ``memories.id`` and of ``morpheus_runs``
    rows still present after cleanup. Both must be zero when the engine ran; the
    counts are reported per engine so the run summary can confirm it.
    """
    memory_ids = await _memory_ids_for_run(backend, run_id)
    if memory_ids or run_id:
        async with backend.transactional() as tx:
            ops = await _ops_for(tx)
            for table, column in (
                ("memory_branches", "memory_id"),
                ("memory_versions", "memory_id"),
                ("morpheus_extract_failures", "memory_id"),
                ("memories", "id"),
            ):
                await _delete_ids(ops, table=table, column=column, ids=memory_ids)
    if run_id:
        await _purge_runs(backend, run_id)
    # Any run row whose config still names the test prefix is a leftover of an
    # earlier failed run of this same module: purge it the same way. The scan
    # is bounded; the Python filter is the actual selector.
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        # Two bounded passes: a purge can expose more prefixed rows, but a
        # third pass would only loop on rows this module never created.
        for _ in range(2):
            stale = [cid for cid, cfg in await _select_run_configs(ops) if _config_contains_prefix(cfg)]
            if not stale:
                break
            for sid in stale:
                await _purge_runs(backend, sid)
    prefix_leftover = 0
    runs_leftover = 0
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        if memory_ids:
            prefix_leftover += await _count_ids(ops, "memories", "id", memory_ids)
        if run_id:
            runs_leftover += await _count_ids(ops, "morpheus_runs", "id", [run_id])
        # The run rows this module can leave behind are exactly the runs whose
        # config embeds the test prefix (the seeded member ids), so the same
        # bounded scan the stale-run purge above uses is the count source.
        for cid, cfg in await _select_run_configs(ops):
            if _config_contains_prefix(cfg):
                runs_leftover += 1
    return prefix_leftover, runs_leftover


def _member_ids(engine: str, suffix: str) -> list[str]:
    return [f"{ID_PREFIX}-{engine}-{owner}-{index}-{suffix}" for owner in ("alice", "bob") for index in range(3)]


async def _seed_and_begin(backend: Any, engine: str, suffix: str) -> tuple[list[str], str]:
    member_ids = _member_ids(engine, suffix)
    now = datetime.now(timezone.utc)
    for owner in ("alice", "bob"):
        for index in range(3):
            mid = f"{ID_PREFIX}-{engine}-{owner}-{index}-{suffix}"
            async with backend.transactional() as tx:
                await backend.memories.insert_memory(
                    tx,
                    memory_id=mid,
                    content=f"content for {mid}",
                    category="facts",
                    subcategory=None,
                    metadata_json="{}",
                    quality_rating=50,
                    owner_id=owner,
                    namespace="shared",
                    permission_mode=600,
                    source_model=None,
                    source_provider=None,
                    source_session=None,
                    source_agent=None,
                    verbatim_content=None,
                    created=now,
                    updated=now,
                )
    async with backend.transactional() as tx:
        run_id = await backend.morpheus.begin_run(
            tx,
            triggered_by="api",
            window_hours=24,
            cluster_min_size=3,
            config={"clusters": [{"cluster_id": 0, "member_memory_ids": member_ids}]},
            namespace=None,
        )
    return member_ids, run_id


def _chain_env(monkeypatch: pytest.MonkeyPatch, mode: str, width: int | None = None) -> None:
    """Chain env in place with a run-time-built signing value (no literal assignment).

    ``width`` is the backend's provisioned embedding width (None leaves the
    caller's own value untouched), so the runner's settings agree with the column.
    """
    test_value = os.urandom(16).hex()
    if width is not None:
        monkeypatch.setenv(DIM_ENV, str(width))
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", mode)
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", test_value)
    from mnemos.core import config

    config._settings = None


def _wire_runner(backend: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the runner's lazy backend lookup at ``backend`` via the lifecycle global."""
    from mnemos.core import lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", backend)


def _changed_expectation(member_ids: list[str]) -> set[str]:
    return {mid for mid in member_ids if mid.split("-")[-2] in ("1", "2")}


async def _fetch_chain_rows(backend: Any, memory_ids: list[str]) -> list[dict[str, Any]]:
    """Read every audit row for the scenario's memory ids, oldest first.

    The per-memory ORDER BY signed_at is the storage order the chain was
    written in. The final sort over the rendered timestamp strings is only
    a tie-breaker safety net for reads that span memory ids; within one
    chain the SQL order is authoritative (sorting driver-rendered strings
    can reorder same-second entries on engines that render microseconds
    differently).
    """
    from mnemos.audit import memory_id_to_audit_bytes

    rows: list[dict[str, Any]] = []
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        for memory_id in memory_ids:
            for row in await ops.fetchall(
                "SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash, op, payload_hash, writer_id, "
                "writer_pubkey, signature, signed_at FROM memory_audit_chain WHERE memory_id = ? ORDER BY signed_at ASC",
                memory_id_to_audit_bytes(memory_id),
            ):
                rows.append(dict(row))
    return rows


def _signed_at_text(value: Any) -> str:
    """Render a stored ``signed_at`` the way the production chain reader does.

    Mirrors ``mnemos.audit.route_helper._signed_at_candidates``'s
    normalization: a naive timestamp is UTC wall-clock and gains the
    ``+00:00`` offset; a space-separated render is normalized to the ISO
    ``T`` form so the reconstructed string matches the one the writer
    signed byte-for-byte.
    """
    if hasattr(value, "isoformat"):
        stamp = value.isoformat()
        if hasattr(value, "tzinfo") and getattr(value, "tzinfo", None) is None:
            stamp += "+00:00"
        return stamp
    text = str(value).strip()
    if " " in text:
        text = text.replace(" ", "T", 1)
    if text and not text.endswith("Z") and "+" not in text:
        text += "+00:00"
    return text


def _signed_entry(row: dict[str, Any]) -> Any:
    """Rebuild the signed entry a stored row carries, or ``None`` if none verifies.

    The payload version is part of the signed bytes but is not stored, so
    every supported version is tried against the stored ``signed_at`` text;
    exactly one can verify.
    """
    from mnemos.audit import AuditEntry, verify_entry
    from mnemos.audit.crypto import SUPPORTED_PAYLOAD_VERSIONS

    for payload_version in sorted(SUPPORTED_PAYLOAD_VERSIONS):
        entry = AuditEntry(
            entry_id=row["entry_id"],
            memory_id=row["memory_id"],
            prev_entry_id=row["prev_entry_id"],
            prev_entry_hash=row["prev_entry_hash"],
            op=row["op"],
            payload_hash=row["payload_hash"],
            writer_id=row["writer_id"],
            writer_pubkey=row["writer_pubkey"],
            signed_at=_signed_at_text(row["signed_at"]),
            payload_version=payload_version,
        )
        if verify_entry(entry, row["signature"]):
            return entry
    return None


def _assert_entry_signatures_verify(rows: list[dict[str, Any]]) -> None:
    """Every stored entry's signature must verify against the STORED timestamp.

    The entry is signed with the ISO 8601 UTC string the builder produced;
    the column must round trip to that exact string, or the signature no
    longer verifies on read. This is the Db2 regression pin: an ISO string
    with ``T``/``Z``/offset bound straight into a TIMESTAMP column is
    rejected by Db2 (SQL0180N), and a lossy render (truncated
    microseconds, dropped offset) would verify as a different string.
    """
    assert rows, "no audit entries to verify"
    for row in rows:
        assert _signed_entry(row) is not None, (
            f"stored entry {row['entry_id'].hex()[:16]} does not verify against its stored signed_at "
            f"({_signed_at_text(row['signed_at'])!r})"
        )


def _assert_entry_shape(rows: list[dict[str, Any]], changed_ids: set[str], *, full: bool = True) -> None:
    """Pin the entry contract; ``full=False`` is best-effort (subset of changed ids)."""
    from mnemos.audit import memory_id_to_audit_bytes

    expected = {memory_id_to_audit_bytes(m) for m in changed_ids}
    assert rows, "no audit entries written for the changed memories"
    seen: set[bytes] = set()
    for row in rows:
        assert row["op"] == "update", f"op must be update, got {row['op']!r}"
        assert row["writer_id"] == WRITER_ID, f"writer_id must be {WRITER_ID}, got {row['writer_id']!r}"
        assert len(row["entry_id"]) == 16 and len(row["memory_id"]) == 16
        assert len(row["signature"]) == 64 and len(row["payload_hash"]) == 32 and len(row["writer_pubkey"]) == 32
        stored = {str(v) for v in row.values()}
        for m in changed_ids:
            assert f"content for {m}" not in stored
        seen.add(row["memory_id"])
    if full:
        assert seen == expected, "audit entries must cover exactly the changed memory ids"
    else:
        assert seen <= expected and seen, "surviving entries must cover only changed ids"


def _assert_prev_continuity(rows: list[dict[str, Any]]) -> None:
    from mnemos.audit import entry_hash

    by_key: dict[bytes, list[dict[str, Any]]] = {}
    for row in rows:
        by_key.setdefault(row["memory_id"], []).append(row)
    for chain in by_key.values():
        # ORDER BY signed_at is the storage order the chain was written in;
        # sorting the driver-rendered timestamp strings is only a tie-breaker
        # safety net, and on engines that render microseconds differently it
        # can reorder same-second entries and break the walk.
        prev: dict[str, Any] | None = None
        for row in chain:
            if prev is None:
                assert (
                    row["prev_entry_id"] is None and row["prev_entry_hash"] is None
                ), "first entry must have no predecessor"
            else:
                assert row["prev_entry_id"] == prev["entry_id"], "entry_id continuity broken"
                pe = _signed_entry(prev)
                assert pe is not None, "predecessor signature must verify"
                assert row["prev_entry_hash"] == entry_hash(pe, prev["signature"]), "prev_entry_hash mismatch"
            prev = row


class _FailingAuditRepo:
    """Wraps a real audit repository and fails the Nth insert (neutral wording)."""

    def __init__(self, inner: Any, fail_at: int) -> None:
        self._inner = inner
        self._fail_at = fail_at
        self._inserts = 0

    async def get_latest_audit_entry(self, tx: Any, memory_id: bytes) -> Any:
        return await self._inner.get_latest_audit_entry(tx, memory_id)

    async def insert_audit_entry(self, tx: Any, **kwargs: Any) -> None:
        self._inserts += 1
        if self._inserts == self._fail_at:
            raise RuntimeError("injected audit write failure (3rd write)")
        await self._inner.insert_audit_entry(tx, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _inject_failing_audit_repo(backend: Any, monkeypatch: pytest.MonkeyPatch, fail_at: int) -> None:
    """Override the ``audit_chain`` property on its defining class (found via __mro__).

    The property is read-only on every backend, so setattr on the instance fails; the
    class property is overridden instead and monkeypatch restores it on teardown.
    """
    repo_cls = next((k for k in type(backend).__mro__ if isinstance(k.__dict__.get("audit_chain"), property)), None)
    assert repo_cls is not None, "backend must expose an audit_chain property"
    original = backend.audit_chain
    monkeypatch.setattr(
        repo_cls, "audit_chain", property(lambda self, _r=_FailingAuditRepo(original, fail_at): _r), raising=True
    )


def _count_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records if r.name == "mnemos.domain.morpheus.runner" and "AUDIT_MORPHEUS" in r.getMessage()
    ]


#: Regression markers that must never surface in a passing run's captured
#: logs: Db2 native :name bind rejection, Db2 compat ROWNUM (SQL0206N),
#: MariaDB 1146 missing table, and the Db2 audit-timestamp SQL0180N.
_REGRESSION_MARKERS = ("SQL0180N", "SQL0206N", "1146", "ROWNUM", "no such table")


def _assert_no_regression_markers(caplog: pytest.LogCaptureFixture) -> None:
    """Fail when any captured log line carries a known regression marker.

    Checks both the log message and any exception text (exc_info) so that
    SQL error codes embedded in exception messages are detected.
    """
    offenders = []
    for r in caplog.records:
        # Check the main message
        msg = r.getMessage()
        if any(m in msg for m in _REGRESSION_MARKERS):
            offenders.append(msg)
            continue
        # Check exception text if present
        if r.exc_info:
            exc_type, exc_value, exc_tb = r.exc_info
            exc_text = str(exc_value) if exc_value else ""
            if any(m in exc_text for m in _REGRESSION_MARKERS):
                offenders.append(f"{msg} (exception: {exc_text})")
    assert not offenders, f"regression markers appeared in captured logs: {offenders}"


async def _stamped_ids(backend: Any, member_ids: list[str]) -> set[str]:
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        rows = await ops.fetchall(
            f"SELECT id, consolidated_into FROM memories WHERE id IN ({','.join('?' for _ in member_ids)})", *member_ids
        )
    return {r["id"] for r in rows if r["consolidated_into"] is not None}


@pytest_asyncio.fixture
async def chain_backend(request: pytest.FixtureRequest):
    engine = request.param
    dsn = _dsn(engine)
    if not dsn:
        # One variable serves BOTH Db2 dialect arms: MNEMOS_TEST_DB2_DSN for
        # db2_compat and db2_native alike (the engine id without the dialect
        # suffix). The arm picks the dialect; no second env var exists.
        var = "MNEMOS_TEST_DB2_DSN" if engine.startswith("db2") else f"MNEMOS_TEST_{engine.upper()}_DSN"
        pytest.skip(f"set {var} for live {engine} chain-on audit tests")
    backend = await _open_backend(engine, dsn)
    try:
        yield backend
    finally:
        await _close_backend(backend)


async def _run_chain_scenario(
    backend: Any,
    engine: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str | None,
    inject_failure: bool,
    second_pass: bool,
    caplog: pytest.LogCaptureFixture | None = None,
) -> None:
    """One chain-on scenario shared by every engine arm.

    ``mode`` None runs the plain chain-on contract; ``inject_failure`` fails the 3rd
    audit write; ``second_pass`` consolidates twice. The chain env is always set:
    audit_chain_enabled() returns True for {"on","required"}, so passing the mode
    through never disables the chain; "required" additionally sets the required flag.
    """
    _chain_env(monkeypatch, mode or "on", await provisioned_embedding_width(backend))
    _wire_runner(backend, monkeypatch)
    run_id = ""
    prefix_leftover = 0
    runs_leftover = 0
    try:
        member_ids, run_id = await _seed_and_begin(backend, engine, uuid.uuid4().hex[:12])
        changed = _changed_expectation(member_ids)
        if inject_failure:
            _inject_failing_audit_repo(backend, monkeypatch, fail_at=3)
        from mnemos.domain.morpheus import runner

        if mode == "required":
            with pytest.raises(RuntimeError, match="injected audit write failure"):
                await runner.phase_consolidate(None, run_id)
            assert await _fetch_chain_rows(backend, member_ids) == [], "required must roll back every audit row"
            assert await _stamped_ids(backend, member_ids) == set(), "required must roll back the data mutation"
        elif mode == "on":
            if caplog is not None:
                with caplog.at_level(logging.WARNING, logger="mnemos.domain.morpheus.runner"):
                    consolidated = await runner.phase_consolidate(None, run_id)
            else:
                consolidated = await runner.phase_consolidate(None, run_id)
            assert consolidated == 4, "mode on keeps the data transaction committed"
            rows = await _fetch_chain_rows(backend, member_ids)
            _assert_entry_shape(rows, changed, full=False)
            _assert_entry_signatures_verify(rows)
            warnings = _count_warnings(caplog) if caplog is not None else []
            assert len(warnings) == 1, f"mode on must log exactly one warning, got {len(warnings)}"
            assert len(warnings[0].getMessage()) <= 500, "the warning must stay bounded"
            assert await _stamped_ids(backend, member_ids) == changed, "mode on keeps every data write committed"
            assert len(rows) == len(changed) - 1, f"mode on keeps the {len(changed) - 1} entries before the failure"
        else:
            if caplog is not None:
                with caplog.at_level(logging.WARNING, logger="mnemos.domain.morpheus.runner"):
                    consolidated = await runner.phase_consolidate(None, run_id)
            else:
                consolidated = await runner.phase_consolidate(None, run_id)
            assert consolidated == 4
            rows = await _fetch_chain_rows(backend, member_ids)
            _assert_entry_shape(rows, changed)
            _assert_entry_signatures_verify(rows)
            assert len(rows) == len(changed), f"expected {len(changed)} entries, got {len(rows)}"
            if second_pass:
                # Reset consolidated markers so the second pass can write audit entries again
                async with backend.transactional() as tx:
                    ops = await _ops_for(tx)
                    for mid in changed:
                        await ops.execute(
                            "UPDATE memories SET consolidated_into = NULL, morpheus_run_id = NULL WHERE id = ?", mid
                        )
                await runner.phase_consolidate(None, run_id)
                rows = await _fetch_chain_rows(backend, member_ids)
                _assert_entry_shape(rows, changed)
                _assert_entry_signatures_verify(rows)
                _assert_prev_continuity(rows)
                assert len(rows) == 2 * len(changed), f"expected {2 * len(changed)} entries after second pass, got {len(rows)}"
    finally:
        prefix_leftover, runs_leftover = await _cleanup_scenario(backend, run_id)
    print(
        f"[chain-on-audit] {engine}: leftover rows = 0 "
        f"(test-prefix memories = {prefix_leftover}, morpheus_runs = {runs_leftover})",
        file=sys.stderr,
    )
    assert prefix_leftover == 0, f"{engine}: {prefix_leftover} test-prefix rows survived cleanup"
    assert runs_leftover == 0, f"{engine}: {runs_leftover} morpheus_runs rows survived cleanup"


@pytest.mark.asyncio
@pytest.mark.parametrize("chain_backend", ENGINES, indirect=True)
async def test_chain_on_writes_one_entry_per_changed_memory(
    chain_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Chain on: one audit entry per changed memory (regression: Db2 :name bind,
    Db2 SQL0206N ROWNUM, MariaDB 1146 missing table — all asserted gone)."""
    with caplog.at_level(logging.WARNING):
        await _run_chain_scenario(
            chain_backend,
            chain_backend._chain_audit_engine,
            monkeypatch,
            mode=None,
            inject_failure=False,
            second_pass=False,
        )
    _assert_no_regression_markers(caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize("chain_backend", ENGINES, indirect=True)
async def test_chain_on_prev_chain_continuity_across_two_consolidations(
    chain_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Chain on: a second consolidation extends each memory's chain (prev_entry_id and
    entry hash continuity; each signature verifies)."""
    with caplog.at_level(logging.WARNING):
        await _run_chain_scenario(
            chain_backend,
            chain_backend._chain_audit_engine,
            monkeypatch,
            mode=None,
            inject_failure=False,
            second_pass=True,
        )
    _assert_no_regression_markers(caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize("chain_backend", ENGINES, indirect=True)
async def test_chain_mode_on_keeps_data_and_logs_one_warning(
    chain_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode on: failed audit write leaves every data commit intact; one bounded warning."""
    with caplog.at_level(logging.WARNING):
        await _run_chain_scenario(
            chain_backend,
            chain_backend._chain_audit_engine,
            monkeypatch,
            mode="on",
            inject_failure=True,
            second_pass=False,
            caplog=caplog,
        )
    _assert_no_regression_markers(caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize("chain_backend", ENGINES, indirect=True)
async def test_chain_mode_required_rolls_back_everything(
    chain_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode required: failed audit write aborts and rolls back everything."""
    with caplog.at_level(logging.WARNING):
        await _run_chain_scenario(
            chain_backend,
            chain_backend._chain_audit_engine,
            monkeypatch,
            mode="required",
            inject_failure=True,
            second_pass=False,
        )
    _assert_no_regression_markers(caplog)


@pytest.mark.asyncio
async def test_sqlite_chain_on_contract(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from mnemos.core import config
    from mnemos.persistence import SqliteBackend

    backend = SqliteBackend(tmp_path / "chain_audit.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await backend.open()
    try:
        await _run_chain_scenario(backend, "sqlite", monkeypatch, mode=None, inject_failure=False, second_pass=True)
    finally:
        await backend.close()
        config._settings = None


@pytest.mark.asyncio
async def test_sqlite_chain_mode_on_injected_failure(
    tmp_path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from mnemos.core import config
    from mnemos.persistence import SqliteBackend

    backend = SqliteBackend(tmp_path / "chain_mode_on.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await backend.open()
    try:
        await _run_chain_scenario(
            backend, "sqlite", monkeypatch, mode="on", inject_failure=True, second_pass=False, caplog=caplog
        )
    finally:
        await backend.close()
        config._settings = None


@pytest.mark.asyncio
async def test_sqlite_chain_mode_required_injected_failure(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    from mnemos.core import config
    from mnemos.persistence import SqliteBackend

    backend = SqliteBackend(
        tmp_path / "chain_mode_required.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    )
    await backend.open()
    try:
        await _run_chain_scenario(
            backend, "sqlite", monkeypatch, mode="required", inject_failure=True, second_pass=False
        )
    finally:
        await backend.close()
        config._settings = None


def test_mariadb_backend_provisions_audit_chain_ddl() -> None:
    """MariaDB's open() DDL list includes the audit-chain tables (regression: 1146)."""
    from mnemos.persistence.mariadb import _INIT_DDLS
    from mnemos.persistence.mysql import _DDL_MEMORY_AUDIT_CHAIN, _DDL_MEMORY_AUDIT_ROOTS

    assert _DDL_MEMORY_AUDIT_CHAIN in _INIT_DDLS, "MariaDB must provision memory_audit_chain"
    assert _DDL_MEMORY_AUDIT_ROOTS in _INIT_DDLS, "MariaDB must provision memory_audit_roots"
    assert "memory_audit_chain" in _DDL_MEMORY_AUDIT_CHAIN.lower()


class _RecordingCursor:
    """A DB-API cursor recording every statement; supports sync and async contexts."""

    description: tuple = ()

    def __init__(self, sink: list) -> None:
        self._sink = sink

    async def execute(self, sql: str, params: Any = None) -> None:
        self._sink.append((" ".join(sql.split()), params))

    async def fetchone(self) -> Any:
        return None

    async def fetchall(self) -> list:
        return []

    async def close(self) -> None:
        return None

    def __enter__(self) -> _RecordingCursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    async def __aenter__(self) -> _RecordingCursor:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class _RecordingConn:
    def __init__(self, sink: list) -> None:
        self._sink = sink

    def cursor(self) -> _RecordingCursor:
        return _RecordingCursor(self._sink)


def _recorded_audit_repo_sql(repo_cls: Any) -> list[tuple[str, Any]]:
    """Run ``get_latest_audit_entry`` against a recording fake; return SQL+params.

    MySQL-family repos guard tx with isinstance(_MysqlTransaction); Db2 resolves
    tx.conn. Build the tx each repo accepts.
    """
    import asyncio

    sink: list[tuple[str, Any]] = []
    conn = _RecordingConn(sink)
    if repo_cls.__module__.startswith("mnemos.persistence.mysql"):
        from mnemos.persistence.mysql import _MysqlTransaction

        tx: Any = _MysqlTransaction(conn)
    else:
        tx = SimpleNamespace(conn=conn)

    async def run() -> None:
        await repo_cls().get_latest_audit_entry(tx, b"\x00" * 16)

    asyncio.run(run())
    return sink


def test_db2_audit_repository_emits_native_sql() -> None:
    """Db2 audit repo emits ? binds and FETCH FIRST, never ROWNUM (regression: :name bind,
    SQL0206N)."""
    from mnemos.persistence.db2 import Db2AuditChainRepository

    executed = _recorded_audit_repo_sql(Db2AuditChainRepository)
    assert executed, "the latest-entry read must run"
    for sql, _p in executed:
        upper = sql.upper()
        assert "ROWNUM" not in upper, "Db2 must not use ROWNUM (SQL0206N)"
        assert ":memory_id" not in sql and ":entry_id" not in sql, "Db2 must not use :name binds"
        assert "?" in sql, "Db2 native SQL uses ? positional binds"
        assert "FETCH FIRST" in upper, "Db2 caps rows with FETCH FIRST"


def test_mysql_family_audit_repository_emits_mysql_binds() -> None:
    """MySQL-family audit repo emits %s binds, never :name."""
    from mnemos.persistence.mysql import MysqlAuditChainRepository

    executed = _recorded_audit_repo_sql(MysqlAuditChainRepository)
    assert executed, "the latest-entry read must run"
    for sql, params in executed:
        assert ":memory_id" not in sql and "$" not in sql
        assert "%s" in sql, "MySQL-family SQL uses %s positional binds"
        assert isinstance(params, tuple), "MySQL-family binds travel as a positional tuple"
