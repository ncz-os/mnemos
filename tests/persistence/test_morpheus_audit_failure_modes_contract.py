"""Audit failure-mode contract for the MORPHEUS consolidation and CHARON import paths.

The production contract under test (base branch, O04 fixes):

* ``mnemos/domain/morpheus/runner.py`` re-raises transaction-fatal audit
  errors (deadlock / lock timeout / aborted transaction) instead of
  swallowing them in mode ``on`` — the server already rolled the data
  transaction back, so continuing would report success on a broken run.
* Audit-LOCAL errors (unique-constraint violation, signing/encode
  failure) stay swallowable in mode ``on``: the savepoint isolates the
  audit statement, the data transaction commits, and exactly one bounded
  warning is logged.
* ``mnemos/portability/charon.py`` writes the import audit entry OUTSIDE
  the duplicate-swallowing insert try/except, so a failing audit insert
  is never misread as a duplicate memory; mode ``required`` rolls the
  whole import back, mode ``on`` keeps the data and logs one warning.

Every engine arm runs when its DSN env var is set; SQLite always runs.
Each scenario prefixes every id it creates with a unique per-run string,
deletes exactly those ids in a ``finally``, and asserts a zero prefix
delta per engine.

The injected engine errors mirror what the servers actually raise:

* MySQL/MariaDB: ``OperationalError(1213, 'Deadlock found ...')``
* Postgres: a deadlock-detected exception with sqlstate 40P01 (and the
  aborted-transaction state 25P02 as a follow-on shape)
* Oracle: ``ORA-00060`` deadlock text
* Db2: ``SQL0911N`` (SQLSTATE 40001) text

A test that finds a real defect in the production fixes is marked with a
strict ``xfail`` carrying the exact error in the reason, never weakened.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from tests.persistence.test_morpheus_consolidation_audit_chain_contract import (
    ENGINES,
    _chain_env,
    _close_backend,
    _config_contains_prefix,
    _dsn,
    _fetch_chain_rows,
    _open_backend,
    _ops_for,
    _purge_runs,
    _row_limit,
    _select_run_configs,
    _settings,
    _stamped_ids,
    _wire_runner,
)

ID_PREFIX = "mnemos-failmodes"
#: Every engine arm exercised: sqlite plus the six live ids, db2 split into
#: the two dialect arms (``db2_compat`` / ``db2_native``) sharing one DSN.
ALL_ARMS = ("sqlite",) + ENGINES
#: The arms whose consolidation runs against a live server engine.
LIVE_ARMS = ENGINES


def _run_tag() -> str:
    return uuid.uuid4().hex[:12]


# ── injected error factories ─────────────────────────────────────────────────
#
# Each factory builds the error the engine's driver raises for a deadlock /
# lock timeout, carrying the structured attributes (errno / sqlstate) the
# production classifier reads. A fresh exception is built per injection.


def _sqlite_deadlock() -> Exception:
    """A driver-independent deadlock shape for the sqlite arm.

    Carries the same structured attributes the production classifier
    reads (errno 1213 / sqlstate 40001) without importing aiomysql,
    which a sqlite-only install may not have.
    """
    exc = Exception("Deadlock found when trying to get lock; try restarting transaction (errno 1213)")
    exc.errno = 1213  # type: ignore[attr-defined]
    exc.sqlstate = "40001"  # type: ignore[attr-defined]
    return exc


def _mysql_deadlock() -> Exception:
    """The exact shape aiomysql/pymysql raise for a server deadlock.

    ``raise_mysql_exception`` builds ``OperationalError(errno, message,
    sqlstate=...)``; the MySQL server sends SQLSTATE ``40001`` with error
    1213 (ER_LOCK_DEADLOCK), so the driver exception carries it. A factory
    that omits the sqlstate builds a shape no real server produces.
    """
    from aiomysql import OperationalError

    return OperationalError(
        1213, "Deadlock found when trying to get lock; try restarting transaction", sqlstate="40001"
    )


def _postgres_deadlock() -> Exception:
    """A deadlock-detected error carrying sqlstate 40P01 (asyncpg shape)."""
    from asyncpg.exceptions import DeadlockDetectedError

    return DeadlockDetectedError("deadlock detected")


def _postgres_aborted() -> Exception:
    """The aborted-transaction state 25P02 (the follow-on shape)."""
    from asyncpg.exceptions import InFailedSQLTransactionError

    return InFailedSQLTransactionError(
        "current transaction is aborted, commands ignored until end of transaction block"
    )


def _oracle_deadlock() -> Exception:
    return Exception("ORA-00060: deadlock detected while waiting for resource")


def _db2_deadlock() -> Exception:
    exc = Exception("SQL0911N Reason Code 2. Deadlock or timeout detected.")
    exc.sqlstate = "40001"  # type: ignore[attr-defined]
    return exc


FATAL_ERROR_FACTORIES: dict[str, Any] = {
    # SQLite has no server-side deadlock here; the sqlite shape carries the
    # same errno/sqlstate the production classifier reads, without needing
    # the aiomysql driver installed.
    "sqlite": _sqlite_deadlock,
    "postgres": _postgres_deadlock,
    "mysql": _mysql_deadlock,
    "mariadb": _mysql_deadlock,
    "oracle": _oracle_deadlock,
    "db2_compat": _db2_deadlock,
    "db2_native": _db2_deadlock,
}

#: The audit-LOCAL shapes: a unique-constraint violation on the audit insert.
#: These stay swallowable in mode ``on`` on every engine.
_LOCAL_UNIQUE_TEXTS = {
    "sqlite": "UNIQUE constraint failed: memory_audit_chain.entry_id",
    "postgres": 'duplicate key value violates unique constraint "memory_audit_chain_pkey"',
    "mysql": "Duplicate entry 'abc' for key 'memory_audit_chain.PRIMARY'",
    "mariadb": "Duplicate entry 'abc' for key 'memory_audit_chain.PRIMARY'",
    "oracle": "ORA-00001: unique constraint (MNEMOS.SYS_C00001) violated",
    "db2_compat": "SQLSTATE=23505 SQL00001N duplicate key value",
    "db2_native": "SQLSTATE=23505 SQL00001N duplicate key value",
}


def _local_unique_error(engine: str):
    """Build the audit-LOCAL unique-constraint error the engine's driver raises.

    Shapes mirror the real drivers: SQLite ``sqlite3.IntegrityError``,
    MySQL/MariaDB ``IntegrityError(1062, ..., sqlstate='23000')`` (the
    server sends SQLSTATE 23000 for ER_DUP_ENTRY), Postgres
    ``UniqueViolationError`` (23505), Oracle/Db2 text-carrying exceptions.
    None of these classify transaction-fatal, so mode ``on`` swallows them
    with the savepoint on every engine.
    """
    text = _LOCAL_UNIQUE_TEXTS[engine]

    def build() -> Exception:
        if engine == "sqlite":
            import sqlite3

            return sqlite3.IntegrityError(text)
        if engine in ("mysql", "mariadb"):
            from aiomysql import IntegrityError

            return IntegrityError(1062, text, sqlstate="23000")
        if engine == "postgres":
            from asyncpg.exceptions import UniqueViolationError

            return UniqueViolationError(text)
        exc = Exception(text)
        if engine.startswith("db2"):
            exc.sqlstate = "23505"  # type: ignore[attr-defined]
        return exc

    return build


LOCAL_ERROR_FACTORIES: dict[str, Any] = {engine: _local_unique_error(engine) for engine in _LOCAL_UNIQUE_TEXTS}


def _fatal_shape_names(arm: str) -> tuple[str, ...]:
    """The fatal error shapes exercised for one arm."""
    if arm == "postgres":
        return ("40P01", "25P02")
    return ("primary",)


# ── wrappers around the audit writer ─────────────────────────────────────────


class _InjectingAuditRepo:
    """Wrap a real audit repository; raise ``factory()`` on the Nth insert.

    ``factory`` returns a fresh exception per call so the injected error
    carries the engine's structured attributes (errno / sqlstate) exactly
    as the driver would. Every other attribute forwards to the inner
    repository unchanged.
    """

    def __init__(self, inner: Any, fail_at: int, factory: Any) -> None:
        self._inner = inner
        self._fail_at = fail_at
        self._factory = factory
        self.inserts = 0

    async def get_latest_audit_entry(self, tx: Any, memory_id: bytes) -> Any:
        return await self._inner.get_latest_audit_entry(tx, memory_id)

    async def insert_audit_entry(self, tx: Any, **kwargs: Any) -> None:
        self.inserts += 1
        if self.inserts == self._fail_at:
            raise self._factory()
        await self._inner.insert_audit_entry(tx, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _inject_error(backend: Any, monkeypatch: pytest.MonkeyPatch, fail_at: int, factory: Any) -> None:
    """Override the backend's ``audit_chain`` property with the injecting wrapper."""
    repo_cls = next((k for k in type(backend).__mro__ if isinstance(k.__dict__.get("audit_chain"), property)), None)
    assert repo_cls is not None, "backend must expose an audit_chain property"
    original = backend.audit_chain
    monkeypatch.setattr(
        repo_cls,
        "audit_chain",
        property(lambda self, _r=_InjectingAuditRepo(original, fail_at, factory): _r),
        raising=True,
    )


# ── seeding / cleanup helpers ────────────────────────────────────────────────


async def _seed_cluster(backend: Any, tag: str, *, arm: str, size: int = 4) -> list[str]:
    """Seed ``size`` same-owner memories under one run-less namespace + cluster.

    The ids carry ``tag`` so cleanup deletes exactly them; the cluster is
    planted straight into the run config the way the consolidation contract
    test seeds it. ``size`` defaults to 4 so the consolidation changes 3
    members (one canonical survivor), giving the audit writer 3 inserts —
    enough for a fail-at-3 injection to land on the last write.
    """
    member_ids = [f"{ID_PREFIX}-{tag}-{arm}-{index}" for index in range(size)]
    now = datetime.now(timezone.utc)
    for mid in member_ids:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id=mid,
                content=f"content for {mid}",
                category="facts",
                subcategory=None,
                metadata_json="{}",
                quality_rating=50,
                owner_id="alice",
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
    return member_ids


async def _begin_run(backend: Any, member_ids: list[str]) -> str:
    async with backend.transactional() as tx:
        return await backend.morpheus.begin_run(
            tx,
            triggered_by="api",
            window_hours=24,
            cluster_min_size=3,
            config={"clusters": [{"cluster_id": 0, "member_memory_ids": member_ids}]},
            namespace=None,
        )


async def _audit_keys_for(backend: Any, ids: list[str]) -> list[bytes]:
    from mnemos.audit import memory_id_to_audit_bytes

    return [memory_id_to_audit_bytes(i) for i in ids]


async def _audit_rows_for_ids(backend: Any, ids: list[str]) -> int:
    """Count ``memory_audit_chain`` rows for the exact memory ids given."""
    if not ids:
        return 0
    keys = await _audit_keys_for(backend, ids)
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        placeholders = ",".join("?" for _ in keys)
        row = await ops.fetchone(
            f"SELECT COUNT(*) AS n FROM memory_audit_chain WHERE memory_id IN ({placeholders})", *keys
        )
        return int(next(iter(row.values())) if row else 0)


async def _prefix_delta(backend: Any, prefix: str) -> int:
    """Rows carrying the run prefix still present after cleanup (bounded scans).

    Counts ``memories`` rows whose id starts with ``prefix`` plus every
    ``morpheus_runs`` row whose config embeds it. The scans are bounded;
    the Python filter is the actual selector. A non-zero delta means a
    previous scenario on this engine leaked rows, which fails the test
    loudly instead of silently polluting the shared database.
    """
    total = 0
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        rows = await ops.fetchall(f"SELECT id FROM memories{_row_limit(ops.dialect, 5000)}")
        total += sum(1 for r in rows if str(r["id"]).startswith(prefix))
        for _cid, cfg in await _select_run_configs(ops):
            if _config_contains_prefix(cfg):
                total += 1
    return total


async def _cleanup_scenario(backend: Any, run_id: str, member_ids: list[str], prefix: str) -> int:
    """Delete exactly the rows this scenario created; return the prefix delta."""
    if member_ids:
        keys = await _audit_keys_for(backend, member_ids)
        async with backend.transactional() as tx:
            ops = await _ops_for(tx)
            placeholders = ",".join("?" for _ in keys)
            await ops.execute(f"DELETE FROM memory_audit_chain WHERE memory_id IN ({placeholders})", *keys)
            for table, column in (
                ("memory_branches", "memory_id"),
                ("memory_versions", "memory_id"),
                ("morpheus_extract_failures", "memory_id"),
                ("memories", "id"),
            ):
                await ops.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", *member_ids)
    if run_id:
        await _purge_runs(backend, run_id)
    # A purge can expose more prefixed run rows; a third pass would only loop
    # on rows this module never created.
    async with backend.transactional() as tx:
        ops = await _ops_for(tx)
        for _ in range(2):
            stale = [cid for cid, cfg in await _select_run_configs(ops) if _config_contains_prefix(cfg)]
            if not stale:
                break
            for sid in stale:
                await _purge_runs(backend, sid)
    return await _prefix_delta(backend, prefix)


# ── scenario 1: transaction-fatal audit errors ───────────────────────────────


def _sqlite_deadlock() -> Exception:
    """A driver-independent deadlock shape for the sqlite arm.

    Carries the same structured attributes the production classifier
    reads (errno 1213 / sqlstate 40001) without importing aiomysql,
    which a sqlite-only install may not have.
    """
    exc = Exception("Deadlock found when trying to get lock; try restarting transaction (errno 1213)")
    exc.errno = 1213  # type: ignore[attr-defined]
    exc.sqlstate = "40001"  # type: ignore[attr-defined]
    return exc


def _mysql_errno(raised: BaseException) -> Any:
    """The MySQL error number the raised exception carries, or None.

    pymysql/aiomysql raise ``OperationalError(1213, "Deadlock found ...")``
    and expose the server error number as ``args[0]`` (an int); the driver
    sets NO ``errno`` attribute (``raise_mysql_exception`` builds
    ``errorclass(errno, errval, sqlstate=...)`` and the class stores only
    ``sqlstate``). This is the same reading
    ``mnemos.persistence.mysql._mysql_errno`` uses.
    """
    errno_val = getattr(raised, "errno", None)
    if errno_val is None:
        args = getattr(raised, "args", ())
        if args and isinstance(args[0], int) and not isinstance(args[0], bool):
            errno_val = args[0]
    return errno_val


def _assert_original_error_surfaced(arm: str, raised: BaseException) -> None:
    """The ORIGINAL error must surface, never a masking savepoint error."""
    text = str(raised)
    upper = text.upper()
    assert "SAVEPOINT DOES NOT EXIST" not in upper, f"{arm}: a masking savepoint error surfaced: {text!r}"
    assert "1305" not in text or "SAVEPOINT" not in upper, f"{arm}: MySQL 1305 masking error surfaced: {text!r}"
    if arm in ("mysql", "mariadb"):
        assert _mysql_errno(raised) == 1213, f"{arm}: errno 1213 lost: {text!r}"
    elif arm == "postgres":
        state = getattr(raised, "sqlstate", "")
        assert state in {"40P01", "25P02"}, f"{arm}: sqlstate 40P01/25P02 lost: {text!r}"
    elif arm == "oracle":
        assert "ORA-00060" in text, f"{arm}: ORA-00060 lost: {text!r}"
    elif arm.startswith("db2"):
        assert "SQL0911N" in text, f"{arm}: SQL0911N lost: {text!r}"


async def _scenario_transaction_fatal(
    backend: Any,
    arm: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str,
    caplog: pytest.LogCaptureFixture,
    fatal_factory: Any,
) -> None:
    """Both modes must re-raise the ORIGINAL transaction-fatal error.

    Asserts: the original error type surfaces (never a masking savepoint
    error), zero consolidated rows, zero audit rows for the run, exactly
    one bounded log line, and a zero prefix delta after cleanup.
    """
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, mode)
    _wire_runner(backend, monkeypatch)
    run_id = ""
    member_ids: list[str] = []
    try:
        member_ids = await _seed_cluster(backend, tag, arm=arm)
        run_id = await _begin_run(backend, member_ids)
        _inject_error(backend, monkeypatch, fail_at=3, factory=fatal_factory)
        from mnemos.domain.morpheus import runner

        with caplog.at_level(logging.WARNING, logger="mnemos.domain.morpheus.runner"):
            # Broad raises: the injected error type differs per engine driver
            # (aiomysql/asyncpg may be absent on a sqlite-only box, and Oracle
            # / Db2 inject plain Exceptions). The strict per-engine shape is
            # then pinned by _assert_original_error_surfaced below.
            with pytest.raises(Exception) as excinfo:
                await runner.phase_consolidate(None, run_id)
        _assert_original_error_surfaced(arm, excinfo.value)
        # No partial state: zero consolidated rows, zero audit rows for the run.
        assert await _stamped_ids(backend, member_ids) == set(), f"{arm}: consolidated rows survived the rollback"
        assert await _audit_rows_for_ids(backend, member_ids) == 0, f"{arm}: audit rows survived the rollback"
        # Exactly one bounded log line. In mode on the runner writes its own
        # re-raise warning; in mode required the runner re-raises without a
        # second line (the audit writer already logged the failure), so the
        # bounded-log assertion covers the mode-on shape and the required
        # shape is asserted by the absence of any UNBOUNDED line instead.
        warnings = [r for r in caplog.records if "AUDIT_MORPHEUS" in r.getMessage()]
        if mode == "on":
            assert len(warnings) == 1, f"{arm}: expected exactly one log line, got {len(warnings)}"
            assert len(warnings[0].getMessage()) <= 500, f"{arm}: the log line is not bounded"
        else:
            for record in caplog.records:
                assert len(record.getMessage()) <= 2000, f"{arm}: an unbounded log line was written"
    finally:
        delta = await _cleanup_scenario(backend, run_id, member_ids, prefix)
        print(f"[failure-modes] {arm} fatal/{mode}: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


# ── scenario 2: audit-LOCAL errors ───────────────────────────────────────────


async def _scenario_audit_local(
    backend: Any,
    arm: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Mode on: swallow with the savepoint, data kept, one bounded warning.

    Mode required: the run aborts with nothing left behind.
    """
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, mode)
    _wire_runner(backend, monkeypatch)
    run_id = ""
    member_ids: list[str] = []
    try:
        member_ids = await _seed_cluster(backend, tag, arm=arm)
        run_id = await _begin_run(backend, member_ids)
        _inject_error(backend, monkeypatch, fail_at=3, factory=LOCAL_ERROR_FACTORIES[arm])
        from mnemos.domain.morpheus import runner

        if mode == "on":
            with caplog.at_level(logging.WARNING, logger="mnemos.domain.morpheus.runner"):
                consolidated = await runner.phase_consolidate(None, run_id)
            assert consolidated == 3, f"{arm}: mode on must keep the data transaction committed"
            stamped = await _stamped_ids(backend, member_ids)
            assert len(stamped) == 3, f"{arm}: mode on must keep every data write committed, got {len(stamped)}"
            rows = await _fetch_chain_rows(backend, member_ids)
            # The failing memory has no audit row; the other two do.
            keys = await _audit_keys_for(backend, member_ids)
            audited = {bytes(r["memory_id"]) for r in rows}
            assert audited, f"{arm}: mode on keeps the entries written before the failure"
            assert audited <= set(keys), f"{arm}: audit rows outside the scenario ids"
            assert len(audited) == 2, f"{arm}: expected two audited memories, got {len(audited)}"
            warnings = [r for r in caplog.records if "AUDIT_MORPHEUS" in r.getMessage()]
            assert len(warnings) == 1, f"{arm}: expected exactly one warning, got {len(warnings)}"
            assert "O04-FIX9" in warnings[0].getMessage(), f"{arm}: the warning lost its code marker"
            assert (
                "data transaction unaffected" in warnings[0].getMessage()
            ), f"{arm}: the warning lost its swallow marker"
            assert len(warnings[0].getMessage()) <= 500, f"{arm}: the warning is not bounded"
        else:
            with caplog.at_level(logging.WARNING, logger="mnemos.domain.morpheus.runner"):
                # Broad raises is deliberate: the injected error type differs
                # per engine driver (aiomysql/asyncpg may be absent on a
                # sqlite-only box; Oracle/Db2 inject plain Exceptions). The
                # strict shape is asserted by _assert_original_error_surfaced
                # in the fatal scenario; here the rollback assertions below
                # are the contract.
                with pytest.raises(Exception):
                    await runner.phase_consolidate(None, run_id)
            assert await _stamped_ids(backend, member_ids) == set(), f"{arm}: required must roll back the data"
            assert await _audit_rows_for_ids(backend, member_ids) == 0, f"{arm}: required must roll back the audit"
    finally:
        delta = await _cleanup_scenario(backend, run_id, member_ids, prefix)
        print(f"[failure-modes] {arm} local/{mode}: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


# ── scenario 3: concurrent consolidations (mysql/mariadb only) ───────────────


async def _scenario_concurrent(
    backend: Any,
    arm: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    rounds: int = 8,
) -> None:
    """Two disjoint consolidations at once in one namespace, mode on.

    Every round ends with ``stamped == returned`` and audit rows ==
    stamped, OR the losing run raises with zero audit rows and zero
    stamped for it. Never stamped 0 with orphan audit rows and a reported
    success.
    """
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, "on")
    _wire_runner(backend, monkeypatch)
    run_a = run_b = ""
    member_a: list[str] = []
    member_b: list[str] = []
    try:
        member_a = await _seed_cluster(backend, tag + "-a", arm=arm)
        member_b = await _seed_cluster(backend, tag + "-b", arm=arm)
        run_a = await _begin_run(backend, member_a)
        run_b = await _begin_run(backend, member_b)
        from mnemos.domain.morpheus import runner

        for round_index in range(rounds):
            results = await asyncio.gather(
                runner.phase_consolidate(None, run_a),
                runner.phase_consolidate(None, run_b),
                return_exceptions=True,
            )
            for member_ids, result in zip((member_a, member_b), results):
                if isinstance(result, BaseException):
                    # The losing run raised: it must leave zero audit rows
                    # and zero stamped rows for its ids.
                    assert (
                        await _audit_rows_for_ids(backend, member_ids) == 0
                    ), f"{arm} round {round_index}: losing run left orphan audit rows: {result!r}"
                    assert (
                        await _stamped_ids(backend, member_ids) == set()
                    ), f"{arm} round {round_index}: losing run left stamped rows: {result!r}"
                    continue
                stamped = await _stamped_ids(backend, member_ids)
                assert result == len(
                    stamped
                ), f"{arm} round {round_index}: returned {result} but stamped {len(stamped)}"
                audited = await _audit_rows_for_ids(backend, member_ids)
                assert audited == len(
                    stamped
                ), f"{arm} round {round_index}: audit rows {audited} != stamped {len(stamped)}"
                # Never stamped 0 with orphan audit rows and a reported success.
                if result == 0:
                    assert audited == 0, f"{arm} round {round_index}: stamped 0 with {audited} orphan audit rows"
    finally:
        delta = await _cleanup_scenario(backend, run_a, member_a, prefix + "-a")
        delta += await _cleanup_scenario(backend, run_b, member_b, prefix + "-b")
        print(f"[failure-modes] {arm} concurrent: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


# ── scenario 4: CHARON import audit failure ──────────────────────────────────


def _build_bundle_dir(tmp_path: Path, tag: str, *, size: int = 6) -> Path:
    """Write a minimal MIF bundle directory with ``size`` concepts.

    Each concept carries ``extensions.mnemos:id`` so the import preserves
    the id (the MIF markdown round-trip maps ``properties`` to and from
    the ``extensions`` frontmatter key); the ids carry the run tag for
    exact cleanup.
    """
    from mnemos.portability import mif

    src = tmp_path / f"bundle-{tag}"
    src.mkdir(parents=True, exist_ok=True)
    concepts = []
    for index in range(size):
        mid = f"{ID_PREFIX}-{tag}-charon-{index}"
        md = f"concept-{index}.md"
        (src / md).write_text(
            f"""---
id: {mif.concept_urn(mid)}
type: semantic
created: 2026-12-12T00:00:00+00:00
namespace: default
tags: [facts]
extensions:
  mnemos:id: {mid}
---

Failure-mode bundle content {index}.
""",
            encoding="utf-8",
        )
        concepts.append({"id": mid, "path": md})
    manifest = {
        "version": "1.0.0",
        "backend": "SqliteBackend",
        "count": size,
        "concepts": concepts,
        "sidecars_included": False,
    }
    (src / "mif-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return src


async def _scenario_charon(
    backend: Any,
    arm: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    mode: str,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    """A 6-memory bundle; the audit insert is forced to violate the primary
    key on the 3rd call.

    Mode required: an exception, 0 memories and 0 audit rows left.
    Mode on: 6 memories, 5 audit rows, one bounded warning.
    """
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, mode)
    src = _build_bundle_dir(tmp_path, tag)
    member_ids = [f"{ID_PREFIX}-{tag}-charon-{index}" for index in range(6)]

    class _PkViolationAuditRepo(_InjectingAuditRepo):
        """Force a primary-key violation on the 3rd audit insert."""

        async def insert_audit_entry(self, tx: Any, **kwargs: Any) -> None:
            self.inserts += 1
            if self.inserts == self._fail_at:
                exc = Exception("duplicate key value violates primary key memory_audit_chain_pkey")
                exc.sqlstate = "23505"  # type: ignore[attr-defined]
                raise exc
            await self._inner.insert_audit_entry(tx, **kwargs)

    repo_cls = next((k for k in type(backend).__mro__ if isinstance(k.__dict__.get("audit_chain"), property)), None)
    assert repo_cls is not None, "backend must expose an audit_chain property"
    original = backend.audit_chain
    monkeypatch.setattr(
        repo_cls,
        "audit_chain",
        property(lambda self, _r=_PkViolationAuditRepo(original, 3, None): _r),
        raising=True,
    )
    try:
        from mnemos.portability import charon

        if mode == "required":
            with caplog.at_level(logging.WARNING, logger="mnemos.portability.charon"):
                with pytest.raises(Exception):
                    await charon.import_bundle_to_backend(backend, src)
            assert await _audit_rows_for_ids(backend, member_ids) == 0, f"{arm}: required left audit rows"
            async with backend.transactional() as tx:
                ops = await _ops_for(tx)
                keys = await _audit_keys_for(backend, member_ids)
                placeholders = ",".join("?" for _ in keys)
                row = await ops.fetchone(
                    f"SELECT COUNT(*) AS n FROM memories WHERE id IN ({placeholders})", *member_ids
                )
                left = int(next(iter(row.values()))) if row else 0
            assert left == 0, f"{arm}: required left {left} memory rows"
        else:
            with caplog.at_level(logging.WARNING, logger="mnemos.portability.charon"):
                report = await charon.import_bundle_to_backend(backend, src)
            assert report["memories_inserted"] == 6, f"{arm}: mode on must keep every memory: {report!r}"
            async with backend.transactional() as tx:
                ops = await _ops_for(tx)
                placeholders = ",".join("?" for _ in member_ids)
                row = await ops.fetchone(
                    f"SELECT COUNT(*) AS n FROM memories WHERE id IN ({placeholders})", *member_ids
                )
                left = int(next(iter(row.values()))) if row else 0
            assert left == 6, f"{arm}: mode on must keep all 6 memories, got {left}"
            audited = await _audit_rows_for_ids(backend, member_ids)
            assert audited == 5, f"{arm}: mode on must keep 5 audit rows, got {audited}"
            warnings = [r for r in caplog.records if "AUDIT_CHARON" in r.getMessage()]
            assert len(warnings) == 1, f"{arm}: expected exactly one warning, got {len(warnings)}"
            assert len(warnings[0].getMessage()) <= 500, f"{arm}: the warning is not bounded"
    finally:
        async with backend.transactional() as tx:
            ops = await _ops_for(tx)
            keys = await _audit_keys_for(backend, member_ids)
            placeholders = ",".join("?" for _ in keys)
            await ops.execute(f"DELETE FROM memory_audit_chain WHERE memory_id IN ({placeholders})", *keys)
            # memory_audit_chain.memory_id is BLOB (the 16-byte audit key);
            # memory_branches/memory_versions/memories key on the TEXT id.
            for table, column in (
                ("memory_branches", "memory_id"),
                ("memory_versions", "memory_id"),
                ("memories", "id"),
            ):
                await ops.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", *member_ids)
        delta = await _prefix_delta(backend, prefix)
        print(f"[failure-modes] {arm} charon/{mode}: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


# ── fixtures ─────────────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def failure_backend(request: pytest.FixtureRequest, tmp_path: Path):
    arm = request.param
    if arm == "sqlite":
        from mnemos.persistence import SqliteBackend

        backend = SqliteBackend(tmp_path / "fail.db", _settings("compat"))
        await backend.open()
        try:
            yield backend
        finally:
            await backend.close()
        return
    dsn = _dsn(arm)
    if not dsn:
        var = "MNEMOS_TEST_DB2_DSN" if arm.startswith("db2") else f"MNEMOS_TEST_{arm.upper()}_DSN"
        pytest.skip(f"set {var} for live {arm} failure-mode tests")
    backend = await _open_backend(arm, dsn)
    try:
        yield backend
    finally:
        await _close_backend(backend)


def _arm_of(backend: Any) -> str:
    return getattr(backend, "_chain_audit_engine", "sqlite")


# ── tests ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_transaction_fatal_audit_error_reraises_mode_on(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode on: a transaction-fatal audit error is re-raised; nothing survives."""
    arm = _arm_of(failure_backend)
    await _scenario_transaction_fatal(
        failure_backend,
        arm,
        monkeypatch,
        mode="on",
        caplog=caplog,
        fatal_factory=FATAL_ERROR_FACTORIES[arm],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_transaction_fatal_audit_error_reraises_mode_required(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode required: a transaction-fatal audit error aborts with nothing left."""
    arm = _arm_of(failure_backend)
    await _scenario_transaction_fatal(
        failure_backend,
        arm,
        monkeypatch,
        mode="required",
        caplog=caplog,
        fatal_factory=FATAL_ERROR_FACTORIES[arm],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_postgres_aborted_transaction_state_is_fatal(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The Postgres aborted-transaction state 25P02 is transaction-fatal too."""
    arm = _arm_of(failure_backend)
    if arm != "postgres":
        pytest.skip("25P02 shape is Postgres-specific")
    await _scenario_transaction_fatal(
        failure_backend,
        arm,
        monkeypatch,
        mode="on",
        caplog=caplog,
        fatal_factory=_postgres_aborted,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_audit_local_error_swallowed_mode_on(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode on: an audit-LOCAL error is swallowed with the savepoint; data kept."""
    arm = _arm_of(failure_backend)
    await _scenario_audit_local(
        failure_backend,
        arm,
        monkeypatch,
        mode="on",
        caplog=caplog,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_audit_local_error_aborts_mode_required(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Mode required: an audit-LOCAL error aborts the run; nothing left."""
    arm = _arm_of(failure_backend)
    await _scenario_audit_local(
        failure_backend,
        arm,
        monkeypatch,
        mode="required",
        caplog=caplog,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ("mysql", "mariadb"), indirect=True)
async def test_concurrent_disjoint_consolidations_mysql_family(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two disjoint consolidations at once, mode on, 8 rounds (mysql/mariadb)."""
    await _scenario_concurrent(failure_backend, _arm_of(failure_backend), monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_charon_import_audit_required_rolls_back(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """CHARON import, mode required: an audit failure rolls the whole import back."""
    await _scenario_charon(
        failure_backend, _arm_of(failure_backend), monkeypatch, mode="required", caplog=caplog, tmp_path=tmp_path
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_backend", ALL_ARMS, indirect=True)
async def test_charon_import_audit_on_keeps_data(
    failure_backend: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """CHARON import, mode on: data kept, 5 audit rows, one bounded warning."""
    await _scenario_charon(
        failure_backend, _arm_of(failure_backend), monkeypatch, mode="on", caplog=caplog, tmp_path=tmp_path
    )
