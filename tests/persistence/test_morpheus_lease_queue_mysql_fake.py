"""MORPHEUS lease queue: admission, claiming and leases on the MySQL family.

The queue contract lives on :class:`~mnemos.persistence.base.MorpheusRepository`
and is orchestrated by :mod:`mnemos.persistence.morpheus_queue`; the MySQL and
MariaDB facades supply the dialect-specific statements. These tests exercise
:mod:`mnemos.persistence.mysql` (MySQL) and :mod:`mnemos.persistence.mariadb`
(MariaDB) through a fake driver — no live server required — and pin the
properties the ABC contract promises:

* admission caps the outstanding jobs and reports a full queue distinctly
  from a namespace conflict;
* one outstanding job per namespace, and an all-namespace job conflicts with
  every namespace in both directions;
* exactly one claimer wins a run: the claim first locks the single
  ``morpheus_claim_gate`` row ``FOR UPDATE`` so the liveness check and the
  lease insert are one serialized unit across processes, the candidate
  select is taken with ``FOR UPDATE SKIP LOCKED`` and the win is gated on
  the conditional phase ``UPDATE ... WHERE phase = 'queued'``, so a second
  claimer whose flip matches zero rows falls through instead of
  double-claiming;
* a claim advances past a queued run whose lease insert reports an
  unexpected lease row instead of re-selecting the row it already holds a
  lock on;
* an expired lease surfaces for inspection instead of being replayed, and
  leaves the run claimed;
* the heartbeat renews only a lease this owner still holds live, and an
  expired lease is not revived;
* rollback is refused while a lease is live and allowed once it expires, and
  both fence reads lock the lease row with ``FOR UPDATE``;
* a run admitted outside the queue never consumes an admission slot and is
  never claimed;
* a claim terminates (rather than looping) when the queued set is made only
  of runs that do not carry the queue marker;
* the SQL is MySQL-family dialect: ``%s`` positional binds only, no foreign
  placeholder style, ``FOR UPDATE SKIP LOCKED`` on the candidate read, and
  ``ON DUPLICATE KEY UPDATE`` (not ``ON CONFLICT``) for the lease insert.

The MariaDB repository inherits every queue statement from the MySQL one;
the inheritance and the absence of MySQL-only JSON ``CAST`` in the queue
path are asserted explicitly. The live-server arms live in
``tests/persistence/test_morpheus_lease_queue_mysql.py`` and run only when a
DSN is configured.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    MorpheusQueue,
    MorpheusQueueConflict,
    MorpheusQueueFull,
)
from mnemos.persistence.mariadb import MariadbMorpheusRepository
from mnemos.persistence.mysql import (
    _DDL_MORPHEUS_RUN_LEASES,
    _INIT_DDLS,
    MysqlMorpheusRepository,
)

# ── fake driver ──────────────────────────────────────────────────────────────

#: Monotonic counter so seeded run rows get strictly increasing timestamps;
#: the claim orders candidates by ``(started_at, id)``, and the tests assert
#: that order, so insertion order must survive the fake.
_SEQUENCE = [0]


def _naive(dt: datetime) -> datetime:
    """Normalize a datetime to naive UTC (what the DATETIME(6) columns hold)."""
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


class _RunRow:
    """One ``morpheus_runs`` row as the repository reads it back."""

    def __init__(
        self, run_id: str, *, phase: str | None, config: dict | None, namespace: str | None, status: str = "running"
    ) -> None:
        self.run_id = run_id
        self.phase = phase
        self.config = config
        self.namespace = namespace
        self.status = status
        #: Fixed clock value for the row; ordering by ``(started_at, id)``
        #: uses it so the claim candidate order is deterministic. Seeded in
        #: insertion order so "oldest queued run" is stable in tests.
        self.started_at = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc) + timedelta(microseconds=_SEQUENCE[0])
        _SEQUENCE[0] += 1


class _LeaseRow:
    def __init__(self, run_id: str, owner: str, token: str, expires_at: datetime) -> None:
        self.run_id = run_id
        self.owner = owner
        self.token = token
        self.expires_at = _naive(expires_at)


def _lease_columns(sql: str) -> list[str]:
    """Column names between ``SELECT`` and ``FROM`` of a lease statement."""
    body = " ".join(sql.split()).lower().split("select", 1)[1]
    select_list = body.split(" from ", 1)[0]
    columns: list[str] = []
    for column in ("owner", "token", "live"):
        position = select_list.find(column)
        if position >= 0:
            columns.append((position, column))
    return [column for _position, column in sorted(columns)]


_EXPIRY_RE = re.compile(r"DATE_ADD\(UTC_TIMESTAMP\(6\), INTERVAL (-?\d+) MICROSECOND\)", re.IGNORECASE)


def _expiry_interval(sql: str) -> timedelta:
    """The lease interval a statement's ``DATE_ADD(...)`` deadline carries.

    The repository computes the deadline with the server clock inside the
    statement, so the fake evaluates the same expression against its own
    clock; the interval is the only part of it that varies per call. The
    interval is carried in microseconds, so a sub-second lease keeps its
    fraction instead of truncating to zero.
    """
    match = _EXPIRY_RE.search(sql)
    assert match is not None, f"no DATE_ADD lease deadline in: {sql}"
    return timedelta(microseconds=int(match.group(1)))


class FakeLeaseStore:
    """A tiny in-memory model of the two tables the queue reads and writes.

    Only the statements the queue makes are modelled; everything else is
    recorded and answered with no rows. Enough for the repository to run to
    completion, and the recorded ``executed`` list is what the SQL-shape
    assertions read.

    The repository compares lease deadlines against the server clock
    (``UTC_TIMESTAMP(6)``) inside the statements themselves, so the fake
    carries a ``now`` the tests can move forward to model expiry; the
    ``DATE_ADD(<clock>, INTERVAL n SECOND)`` deadlines are evaluated against
    that same ``now`` when the statement runs.
    """

    def __init__(self) -> None:
        self.runs: list[_RunRow] = []
        self.leases: dict[str, _LeaseRow] = {}
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.pending_sql: str | None = None
        self.pending_params: tuple[Any, ...] = ()
        #: Whether a claim re-seeded the single gate row (INSERT IGNORE).
        self.gate_seeded = False
        #: The fake server clock the lease statements read.
        self.now = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        self.conn = _FakeConn(self)

    # ── run-row helpers used to seed scenarios ────────────────────────────

    def add_run(
        self, run_id: str, *, phase: str | None, config: dict | None, namespace: str | None, status: str = "running"
    ) -> _RunRow:
        row = _RunRow(run_id, phase=phase, config=config, namespace=namespace, status=status)
        self.runs.append(row)
        return row

    def queued_run(self, run_id: str, *, namespace: str | None = "alice", marker: bool = True) -> _RunRow:
        config: dict | None = {}
        if marker:
            config[DURABLE_QUEUE_KEY] = True
        return self.add_run(run_id, phase=QUEUED_PHASE, config=config, namespace=namespace)

    def _select_runs(self, sql: str, params: tuple[Any, ...]) -> list[tuple]:
        """Replay a run-row SELECT against ``self.runs``."""
        flat = " ".join(sql.split()).lower()
        selected = _run_columns(flat)
        rows = [row for row in self.runs if row.status == "running" and row.phase is not None]
        if "where status = 'running' and phase = %s" in flat:
            rows = [row for row in rows if row.phase == params[0]]
            # The claim excludes the runs this transaction already refused
            # (``AND id NOT IN (...)``): the fake replays that exclusion so
            # the loop's advancement past a refused row is observable.
            if "and id not in" in flat:
                excluded = set(params[1:])
                rows = [row for row in rows if row.run_id not in excluded]
            rows.sort(key=lambda row: (row.started_at, row.run_id))
            if "limit 1" in flat:
                rows = rows[:1]
        elif "where id = %s" in flat:
            rows = [row for row in self.runs if row.run_id == params[0]]
        return [tuple(self._column_value(row, column) for column in selected) for row in rows]

    @staticmethod
    def _column_value(row: _RunRow, column: str) -> Any:
        return {
            "id": row.run_id,
            "config": json.dumps(row.config) if row.config is not None else None,
            "namespace": row.namespace,
            "phase": row.phase,
            "status": row.status,
        }[column]

    def _select_leases(self, sql: str, params: tuple[Any, ...]) -> list[tuple]:
        """Replay a lease-row SELECT against ``self.leases``.

        The repository compares ``expires_at`` against the server clock
        inside the statement (``UTC_TIMESTAMP(6)``), so the liveness test is
        evaluated against ``self.now`` — the fake clock the tests move.
        """
        flat = " ".join(sql.split()).lower()
        selected = _lease_columns(flat)
        rows = list(self.leases.values())
        if "where run_id = %s" in flat:
            rows = [row for row in rows if row.run_id == params[0]]
            if "expires_at > utc_timestamp(6)" in flat:
                rows = [row for row in rows if row.expires_at > _naive(self.now)]
        elif "where expires_at > utc_timestamp(6)" in flat:
            rows = [row for row in rows if row.expires_at > _naive(self.now)]
            if "limit 1" in flat:
                rows = rows[:1]
        return [tuple(self._lease_column_value(row, column) for column in selected) for row in rows]

    @staticmethod
    def _lease_column_value(row: _LeaseRow, column: str) -> Any:
        return {"owner": row.owner, "token": row.token, "live": 1}[column]


def _run_columns(flat_sql: str) -> list[str]:
    """Column names between ``SELECT`` and ``FROM`` of a run statement."""
    body = flat_sql.split("select", 1)[1]
    select_list = body.split(" from ", 1)[0]
    columns: list[str] = []
    for column in ("id", "config", "namespace", "phase", "status"):
        position = select_list.find(column)
        if position >= 0:
            columns.append((position, column))
    return [column for _position, column in sorted(columns)]


class _FakeCursor:
    """Replays queue statements against the fake store and records them."""

    def __init__(self, owner: FakeLeaseStore) -> None:
        self._owner = owner
        self._rowcount = 0

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def execute(self, sql: str, params: Any = ()) -> int:
        owner = self._owner
        owner.executed.append((re.sub(r"\s+", " ", sql).strip(), tuple(params or ())))
        owner.pending_sql = sql
        owner.pending_params = tuple(params or ())
        flat = " ".join(sql.split()).upper()
        if flat.startswith("INSERT IGNORE INTO MORPHEUS_CLAIM_GATE"):
            # The claim gate seed: one row, gate_id = 1. The fake keeps the
            # row present from the start; the statement is recorded so the
            # ordering assertions can see it, and reports one changed row
            # (the repository does not read its rowcount).
            owner.gate_seeded = True
            self._rowcount = 1
            return self._rowcount
        if flat.startswith("INSERT INTO MORPHEUS_RUNS"):
            # ``begin_run``: the id is the table's DEFAULT UUID(); the fake
            # assigns a deterministic id and records the row so the
            # read-back below finds it. The statement binds eight values —
            # the status literal is inline in the SQL, not a parameter.
            triggered_by, started_at, _window_start, _window_end, window_hours, _min_size, config_json, namespace = (
                params
            )
            run_id = f"run-{len(owner.runs) + 1:04d}"
            owner.runs.append(
                _RunRow(
                    run_id,
                    phase=None,
                    config=json.loads(config_json) if config_json else {},
                    namespace=namespace,
                )
            )
            owner.runs[-1].started_at = _naive(started_at)
            self._rowcount = 1
            return self._rowcount
        if flat.startswith("INSERT INTO MORPHEUS_RUN_LEASES"):
            run_id, lease_owner, token = params
            # The expiry is the server clock plus the lease interval,
            # evaluated inside the statement: ``DATE_ADD(UTC_TIMESTAMP(6),
            # INTERVAL n SECOND)``.
            expires_at = _naive(self._owner.now) + _expiry_interval(sql)
            if run_id in owner.leases:
                # ``ON DUPLICATE KEY UPDATE run_id = run_id``: a fresh insert
                # reports one changed row; an untouched duplicate reports
                # zero, which is how the repository tells "taken".
                self._rowcount = 0
                return self._rowcount
            owner.leases[run_id] = _LeaseRow(run_id, lease_owner, token, expires_at)
            self._rowcount = 1
            return self._rowcount
        if flat.startswith("DELETE FROM MORPHEUS_RUN_LEASES"):
            run_id, lease_owner, token = params
            row = owner.leases.get(run_id)
            if (
                row is not None
                and row.owner == lease_owner
                and row.token == token
                and row.expires_at > _naive(owner.now)
            ):
                del owner.leases[run_id]
                self._rowcount = 1
                return self._rowcount
            self._rowcount = 0
            return self._rowcount
        if flat.startswith("UPDATE MORPHEUS_RUN_LEASES"):
            run_id, lease_owner, token = params
            row = owner.leases.get(run_id)
            if (
                row is not None
                and row.owner == lease_owner
                and row.token == token
                and row.expires_at > _naive(owner.now)
            ):
                row.expires_at = _naive(owner.now) + _expiry_interval(sql)
                self._rowcount = 1
                return self._rowcount
            self._rowcount = 0
            return self._rowcount
        if flat.startswith("UPDATE MORPHEUS_RUNS SET PHASE"):
            # Two shapes share this prefix: the plain ``set_phase`` (two
            # parameters) and the conditional claim/promote flips (three).
            if len(params) == 3:
                phase, run_id, current = params
            else:
                phase, run_id = params
                current = None
            row = next((row for row in owner.runs if row.run_id == run_id), None)
            if row is not None and (current is None or row.phase == current):
                row.phase = phase
                self._rowcount = 1
                return self._rowcount
            self._rowcount = 0
            return self._rowcount
        self._rowcount = 0
        return self._rowcount

    async def fetchone(self) -> Any:
        owner = self._owner
        sql = owner.pending_sql or ""
        flat = " ".join(sql.split()).lower()
        if flat.startswith("select gate_id from morpheus_claim_gate"):
            # The claim gate lock: the single row exists once the schema is
            # provisioned (or after the claim repaired it). The fake has no
            # locks to model; the recorded statement is what the ordering
            # assertions read.
            return (1,) if owner.gate_seeded else None
        if "from morpheus_runs" in flat and "where triggered_by = %s" in flat:
            # ``begin_run`` read-back: the row just inserted, by started_at.
            started_at = _naive(owner.pending_params[1])
            for row in reversed(owner.runs):
                if row.started_at == started_at:
                    return (row.run_id,)
            return None
        if flat.startswith("select id, config from morpheus_runs"):
            rows = owner._select_runs(sql, owner.pending_params)
            return rows[0] if rows else None
        if flat.startswith("select owner, token from morpheus_run_leases"):
            rows = owner._select_leases(sql, owner.pending_params)
            return rows[0] if rows else None
        if flat.startswith("select 1 from morpheus_run_leases"):
            rows = owner._select_leases(sql, owner.pending_params)
            return rows[0] if rows else None
        if flat.startswith("select 1 as live from morpheus_run_leases"):
            rows = owner._select_leases(sql, owner.pending_params)
            return rows[0] if rows else None
        return None

    async def fetchall(self) -> Any:
        owner = self._owner
        sql = owner.pending_sql or ""
        flat = " ".join(sql.split()).lower()
        if flat.startswith("select id, config, namespace from morpheus_runs"):
            return owner._select_runs(sql, owner.pending_params)
        if flat.startswith("select owner, token from morpheus_run_leases"):
            return owner._select_leases(sql, owner.pending_params)
        return []

    @property
    def description(self) -> list[tuple[str, ...]]:
        owner = self._owner
        sql = " ".join((owner.pending_sql or "").split()).lower()
        if sql.startswith("select id, config, namespace from morpheus_runs"):
            return [("id", ""), ("config", ""), ("namespace", "")]
        if sql.startswith("select id, config from morpheus_runs"):
            return [("id", ""), ("config", "")]
        if sql.startswith("select owner, token from morpheus_run_leases"):
            return [("owner", ""), ("token", "")]
        return []

    @property
    def rowcount(self) -> int:
        return self._rowcount


class _FakeConn:
    def __init__(self, owner: FakeLeaseStore) -> None:
        self._owner = owner

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._owner)


class FakeMysqlTransaction:
    """A stand-in ``_MysqlTransaction`` that carries the fake connection.

    The repositories reach the connection through ``tx.conn``; the queue
    methods use ``tx.conn`` directly, so this object only has to look like
    the transaction wrapper the facade hands them.
    """

    def __init__(self, store: FakeLeaseStore) -> None:
        self.store = store
        self.conn = store.conn

    @property
    def closed(self) -> bool:
        return False


# ── repository-level tests (MySQL, through the fake driver) ──────────────────


def _repo() -> MysqlMorpheusRepository:
    return MysqlMorpheusRepository()


def _sql(record: FakeLeaseStore, needle: str) -> str:
    """The first executed statement containing ``needle`` (case-insensitive)."""
    for sql, _params in record.executed:
        if needle.lower() in sql.lower():
            return sql
    raise AssertionError(f"no statement contained {needle!r}; recorded: {[s for s, _ in record.executed]}")


@pytest.mark.asyncio
async def test_mysql_family_advertises_the_queue_contract() -> None:
    repo = _repo()
    assert repo.supports_queue is True
    # The MariaDB repository inherits the same flag and every statement.
    assert MariadbMorpheusRepository.supports_queue is True
    for name in (
        "fetch_run",
        "list_outstanding_runs",
        "begin_queued_run",
        "claim_next_run",
        "heartbeat_run",
        "release_run",
        "verify_execution_lease",
        "rollback_blocked_by_lease",
    ):
        assert callable(getattr(repo, name)), name


def test_lease_table_ddl_ships_in_the_mysql_init_ddls() -> None:
    # ``MysqlBackend.open()`` executes the ``_INIT_DDLS`` list verbatim
    # (``_init_ddls`` only substitutes the vector column, and neither the
    # lease nor the gate DDL carries the placeholder), so asserting
    # membership in the shipped list is the exact shipping contract.
    assert _DDL_MORPHEUS_RUN_LEASES in _INIT_DDLS
    # The inline DDL mirrors migration 0079: same table, same columns.
    assert "morpheus_run_leases" in _DDL_MORPHEUS_RUN_LEASES
    assert "expires_at DATETIME(6)" in _DDL_MORPHEUS_RUN_LEASES


def test_init_ddls_renderer_carries_the_shipped_statements() -> None:
    """The ``_init_ddls`` renderer is a thin pass-through of ``_INIT_DDLS``.

    It substitutes only the ``{vector_column}`` placeholder, so every
    statement without the placeholder (the lease and gate DDL included)
    comes out byte-identical. This pins the renderer contract the DDL
    shipping tests rely on, separately from the shipping itself.
    """
    from mnemos.persistence.mysql import _init_ddls

    ddls = _init_ddls(8)
    assert _DDL_MORPHEUS_RUN_LEASES in ddls
    assert len(ddls) == len(_INIT_DDLS)


@pytest.mark.asyncio
async def test_list_outstanding_runs_parses_the_durable_queue_flag() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-a", namespace="alice")
    store.add_run("run-b", phase=None, config=None, namespace=None)
    store.add_run("run-c", phase=QUEUED_PHASE, config={}, namespace="bob")
    tx = FakeMysqlTransaction(store)
    outstanding = await repo.list_outstanding_runs(tx)
    by_id = {row.run_id: row for row in outstanding}
    assert by_id["run-a"].durable_queue is True
    assert by_id["run-c"].durable_queue is False
    # A run with no phase is not unfinished-admission material.
    assert "run-b" not in by_id


@pytest.mark.asyncio
async def test_claim_wins_one_run_and_gates_on_the_conditional_phase_update() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    run_id, config, token = claim
    assert run_id == "run-1"
    assert config.get(DURABLE_QUEUE_KEY) is True
    assert token
    # The run is now claimed and the lease row exists.
    assert store.runs[0].phase == CLAIMED_PHASE
    assert store.leases[run_id].owner == "w1"
    # The candidate read is dialect-correct: SKIP LOCKED on the run table.
    candidate_sql = _sql(store, "from morpheus_runs")
    assert "for update skip locked" in candidate_sql.lower()
    # The lease insert is the MySQL-family upsert, never ON CONFLICT.
    insert_sql = _sql(store, "insert into morpheus_run_leases")
    assert "on duplicate key update" in insert_sql.lower()
    assert "on conflict" not in insert_sql.lower()


@pytest.mark.asyncio
async def test_claim_refuses_while_another_lease_is_live() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    store.queued_run("run-2", namespace="bob")
    tx = FakeMysqlTransaction(store)
    first = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert first is not None
    # One execution at a time: while the first lease is live, the next
    # queued job is not handed out even though another worker asks.
    assert await repo.claim_next_run(tx, owner="w2", lease_seconds=300) is None


@pytest.mark.asyncio
async def test_claim_takes_the_gate_lock_before_the_liveness_read() -> None:
    """The claim check-and-insert is serialized by the gate row lock.

    The liveness read ("is another lease live?") is not a lock on its own:
    two concurrent claimers could both observe "no live lease" and each take
    a different queued run. The claim therefore locks the single
    ``morpheus_claim_gate`` row ``FOR UPDATE`` first — held until the claim
    transaction commits — so a second claimer waits for the first claim's
    lease to become visible.
    """
    store = FakeLeaseStore()
    store.gate_seeded = True  # provisioned with the schema
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    statements = [sql for sql, _params in store.executed]
    # A provisioned gate is locked directly: an INSERT IGNORE first would take
    # a shared lock and then upgrade it, which deadlocks concurrent claimers.
    assert not any("insert ignore into morpheus_claim_gate" in sql.lower() for sql in statements)
    gate_lock = next(i for i, sql in enumerate(statements) if "select gate_id from morpheus_claim_gate" in sql.lower())
    liveness = next(i for i, sql in enumerate(statements) if "from morpheus_run_leases where expires_at" in sql.lower())
    lease_insert = next(i for i, sql in enumerate(statements) if "insert into morpheus_run_leases" in sql.lower())
    # The gate lock precedes the liveness read, and the liveness read precedes
    # the lease insert: the gate lock covers the whole check-and-insert unit.
    assert gate_lock < liveness < lease_insert
    assert "for update" in statements[gate_lock].lower()
    # The gate lock is not SKIP LOCKED: a blocked claimer must WAIT for the
    # holder to commit, not walk past it.
    assert "skip locked" not in statements[gate_lock].lower()


@pytest.mark.asyncio
async def test_claim_repairs_a_missing_gate_row_then_locks_it() -> None:
    store = FakeLeaseStore()
    store.gate_seeded = False  # hand-edited database
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    statements = [sql.lower() for sql, _params in store.executed]
    seed = next(i for i, sql in enumerate(statements) if "insert ignore into morpheus_claim_gate" in sql)
    locks = [i for i, sql in enumerate(statements) if "select gate_id from morpheus_claim_gate" in sql]
    assert locks[0] < seed < locks[-1]
    assert store.gate_seeded is True


@pytest.mark.asyncio
async def test_claim_advances_past_a_run_with_an_unexpected_lease_row() -> None:
    """A refused candidate does not stall the queue.

    When the lease insert reports the run already has a lease row
    (``ON DUPLICATE KEY UPDATE`` changed nothing), the claim treats the run
    as taken — but this transaction holds the run's ``FOR UPDATE`` lock and
    the run is still ``queued``, and SKIP LOCKED does not skip locks held by
    the same transaction. Without excluding the refused run, every pass
    re-selects it and the claim answers None with other runs still waiting;
    the loop must look further down the queue instead.
    """
    store = FakeLeaseStore()
    repo = _repo()
    # run-1 is queued but already carries a lease row (an inconsistent state
    # the claim must survive): an expired one, so the liveness read sees no
    # live lease.
    store.queued_run("run-1", namespace="alice")
    store.leases["run-1"] = _LeaseRow(
        "run-1",
        "old-owner",
        "old-token",
        store.now - timedelta(seconds=60),
    )
    store.queued_run("run-2", namespace="bob")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    # The claim advances past run-1 and takes run-2 instead of spinning on
    # the locked row until the pass counter runs out.
    assert claim is not None
    assert claim[0] == "run-2"
    # The unexpected lease row is left untouched: a lease row is not the
    # claimer's to delete, and run-1 stays queued for operator inspection.
    assert store.leases["run-1"].owner == "old-owner"
    assert store.runs[0].phase == QUEUED_PHASE
    assert store.leases["run-2"].owner == "w1"
    # The exclusion is visible in the candidate read: the second pass asked
    # for runs other than the one it had already been refused.
    candidate_reads = [sql for sql, _p in store.executed if "from morpheus_runs" in sql.lower()]
    assert any("id not in" in sql.lower() for sql in candidate_reads)


@pytest.mark.asyncio
async def test_expired_lease_is_not_reclaimed_and_not_revived() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    run_id, _config, token = claim
    # Move the fake server clock past the deadline: the lease is expired.
    store.now += timedelta(seconds=301)
    # The expired lease is not re-claimed: the run keeps its phase for
    # operator inspection.
    assert await repo.claim_next_run(tx, owner="w2", lease_seconds=300) is None
    assert store.runs[0].phase == CLAIMED_PHASE
    # The stale worker's heartbeat is refused, so it cannot keep writing.
    assert await repo.heartbeat_run(tx, run_id, owner="w1", token=token, lease_seconds=60) is False


@pytest.mark.asyncio
async def test_heartbeat_renews_only_the_live_holder() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=30)
    assert claim is not None
    run_id, _config, token = claim
    before = store.leases[run_id].expires_at
    assert await repo.heartbeat_run(tx, run_id, owner="w1", token=token, lease_seconds=60) is True
    assert store.leases[run_id].expires_at > before
    # A different token (or owner) does not own the lease.
    assert await repo.heartbeat_run(tx, run_id, owner="w1", token="not-the-token", lease_seconds=60) is False
    assert await repo.heartbeat_run(tx, run_id, owner="w2", token=token, lease_seconds=60) is False


@pytest.mark.asyncio
async def test_release_removes_only_a_live_lease_the_caller_holds() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    run_id, _config, token = claim
    # Releasing with the wrong token leaves the lease in place.
    assert await repo.release_run(tx, run_id, owner="w2", token=token) is False
    assert run_id in store.leases
    assert await repo.release_run(tx, run_id, owner="w1", token=token) is True
    assert run_id not in store.leases


@pytest.mark.asyncio
async def test_verify_execution_lease_locks_the_row_and_checks_the_clock() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    run_id, _config, token = claim
    assert await repo.verify_execution_lease(tx, run_id, owner="w1", token=token) is True
    assert await repo.verify_execution_lease(tx, run_id, owner="w1", token="wrong") is False
    # The fence read locks the lease row so a release/re-claim cannot commit
    # between the check and the writes it guards.
    verify_sql = _sql(store, "from morpheus_run_leases where run_id = %s")
    assert "for update" in verify_sql.lower()
    # An expired lease is not live: move the fake server clock past it.
    store2 = FakeLeaseStore()
    store2.queued_run("run-2", namespace="alice")
    tx2 = FakeMysqlTransaction(store2)
    claim2 = await repo.claim_next_run(tx2, owner="w1", lease_seconds=300)
    assert claim2 is not None
    store2.now += timedelta(seconds=301)
    assert await repo.verify_execution_lease(tx2, claim2[0], owner="w1", token=claim2[2]) is False


@pytest.mark.asyncio
async def test_rollback_blocked_tracks_lease_liveness_and_locks() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    assert await repo.rollback_blocked_by_lease(tx, claim[0]) is True
    blocked_sql = _sql(store, "select 1 as live from morpheus_run_leases")
    assert "for update" in blocked_sql.lower()
    # An expired lease does not block: its holder can no longer heartbeat.
    store2 = FakeLeaseStore()
    store2.queued_run("run-2", namespace="alice")
    tx2 = FakeMysqlTransaction(store2)
    claim2 = await repo.claim_next_run(tx2, owner="w1", lease_seconds=300)
    assert claim2 is not None
    store2.now += timedelta(seconds=301)
    assert await repo.rollback_blocked_by_lease(tx2, claim2[0]) is False


@pytest.mark.asyncio
async def test_claim_terminates_when_only_non_queue_rows_are_queued() -> None:
    store = FakeLeaseStore()
    repo = _repo()
    # Queued-phase rows without the durable-queue marker are parked (promoted
    # to claimed), never claimed; the loop must terminate instead of spinning.
    store.queued_run("run-a", marker=False)
    store.queued_run("run-b", marker=False)
    tx = FakeMysqlTransaction(store)
    assert await repo.claim_next_run(tx, owner="w1", lease_seconds=300) is None
    assert all(row.phase == CLAIMED_PHASE for row in store.runs)
    assert not store.leases


@pytest.mark.asyncio
async def test_queue_statements_are_mysql_dialect() -> None:
    """Every statement the queue makes is MySQL-family SQL, never foreign."""
    store = FakeLeaseStore()
    repo = _repo()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    await repo.heartbeat_run(
        tx, store.runs[0].run_id, owner="w1", token=store.leases[store.runs[0].run_id].token, lease_seconds=60
    )
    await repo.release_run(tx, store.runs[0].run_id, owner="w1", token=store.leases[store.runs[0].run_id].token)
    for sql, params in store.executed:
        # Positional ``%s`` binds only — never ``?``, ``$n`` or ``:name``.
        assert "?" not in sql, sql
        assert "$" not in sql, sql
        assert not re.search(r":[a-z_]+\b", sql), sql
        assert "on conflict" not in sql.lower(), sql
        assert "returning" not in sql.lower(), sql
        # Every placeholder has a bound value.
        assert sql.count("%s") == len(params), (sql, params)


@pytest.mark.asyncio
async def test_mariadb_inherits_the_queue_statements() -> None:
    """MariaDB runs the same statements; none uses MySQL-only JSON CAST."""
    repo = MariadbMorpheusRepository()
    assert isinstance(repo, MysqlMorpheusRepository)
    store = FakeLeaseStore()
    store.queued_run("run-1", namespace="alice")
    tx = FakeMysqlTransaction(store)
    claim = await repo.claim_next_run(tx, owner="w1", lease_seconds=300)
    assert claim is not None
    for sql, _params in store.executed:
        # The queue path never touches a JSON-typed column with a cast, so
        # MariaDB's LONGTEXT config needs no override.
        assert "cast(" not in sql.lower(), sql
        assert "json" not in sql.lower(), sql


@pytest.mark.asyncio
async def test_admission_caps_outstanding_jobs_through_the_queue() -> None:
    """Admission runs on top of the repository: cap and conflict are distinct."""
    store = FakeLeaseStore()
    backend = _FakeBackend(FakeMysqlTransaction, store)
    queue = MorpheusQueue(backend, max_outstanding=2)
    admission = await queue.admit_run(window_hours=24, cluster_min_size=3, config={}, namespace="a")
    assert admission.admitted and admission.run_id
    await queue.admit_run(window_hours=24, cluster_min_size=3, config={}, namespace="b")
    with pytest.raises(MorpheusQueueFull):
        await queue.admit_run(window_hours=24, cluster_min_size=3, config={}, namespace="c")
    with pytest.raises(MorpheusQueueConflict):
        await queue.admit_run(window_hours=24, cluster_min_size=3, config={}, namespace=None)


class _FakeBackend:
    """A backend stand-in whose ``transactional`` yields the fake transaction.

    The admission path opens a transaction per call; the fake hands back the
    same store-backed transaction each time, which is what the queue needs
    (the decision and the insert share one unit of work).
    """

    def __init__(self, tx_cls: Any, store: FakeLeaseStore) -> None:
        self.morpheus = MysqlMorpheusRepository()
        self._tx_cls = tx_cls
        self._store = store

    class _TxScope:
        def __init__(self, tx: Any) -> None:
            self._tx = tx

        async def __aenter__(self) -> Any:
            return self._tx

        async def __aexit__(self, *exc: Any) -> None:
            return None

    def transactional(self, *, isolation: Any = None, readonly: bool = False) -> Any:
        return self._TxScope(self._tx_cls(self._store))


def test_lease_clock_helpers_read_the_server_clock() -> None:
    """The deadline expressions read the server clock inside the statement.

    Liveness is judged at the check itself, not at a Python-side reading
    captured when the transaction began (the ABC's fence contract).
    """
    from mnemos.persistence.mysql import _lease_clock_sql, _lease_expiry_sql

    assert _lease_clock_sql() == "UTC_TIMESTAMP(6)"
    assert _lease_expiry_sql(60) == "DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 60000000 MICROSECOND)"


def test_lease_expiry_keeps_sub_second_precision() -> None:
    """A fractional lease keeps its fraction instead of truncating to zero.

    ``expires_at`` is ``DATETIME(6)`` and the clock is ``UTC_TIMESTAMP(6)``,
    so the deadline interval is carried in microseconds: a lease of
    ``0 < lease_seconds < 1`` would otherwise be written as
    ``INTERVAL 0 SECOND`` — a deadline that is already expired against
    ``expires_at > UTC_TIMESTAMP(6)`` the instant it is written.
    """
    from mnemos.persistence.mysql import _lease_expiry_sql

    assert _lease_expiry_sql(0.5) == "DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 500000 MICROSECOND)"
    assert _lease_expiry_sql(1.5) == "DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 1500000 MICROSECOND)"
    assert _lease_expiry_sql(300) == "DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 300000000 MICROSECOND)"


def test_claim_gate_ddl_ships_in_the_mysql_init_ddls() -> None:
    """The claim gate table and its seed row are part of the inline DDL."""
    from mnemos.persistence.mysql import _DDL_MORPHEUS_CLAIM_GATE, _DDL_MORPHEUS_CLAIM_GATE_SEED

    # Same shipping contract as the lease table: ``open()`` executes the
    # ``_INIT_DDLS`` list verbatim.
    assert _DDL_MORPHEUS_CLAIM_GATE in _INIT_DDLS
    assert _DDL_MORPHEUS_CLAIM_GATE_SEED in _INIT_DDLS
    assert "morpheus_claim_gate" in _DDL_MORPHEUS_CLAIM_GATE
    assert "INSERT IGNORE INTO morpheus_claim_gate (gate_id) VALUES (1)" in _DDL_MORPHEUS_CLAIM_GATE_SEED


def test_claim_gate_ddl_ships_in_the_mariadb_init_ddls() -> None:
    """MariaDB's open() provisions the lease and gate tables too.

    The queue statements are inherited unchanged, so the tables they read
    and write must be created by ``MariadbBackend.open`` — the inline DDL
    list imports them from the MySQL module (neither table has a
    JSON-typed column). Asserted against the shipped list for the same
    reason as the MySQL arm above.
    """
    from mnemos.persistence.mariadb import _INIT_DDLS as MARIADB_INIT_DDLS
    from mnemos.persistence.mysql import (
        _DDL_MORPHEUS_CLAIM_GATE,
        _DDL_MORPHEUS_CLAIM_GATE_SEED,
        _DDL_MORPHEUS_RUN_LEASES,
    )

    assert _DDL_MORPHEUS_RUN_LEASES in MARIADB_INIT_DDLS
    assert _DDL_MORPHEUS_CLAIM_GATE in MARIADB_INIT_DDLS
    assert _DDL_MORPHEUS_CLAIM_GATE_SEED in MARIADB_INIT_DDLS


@pytest.mark.parametrize("bad", [0, -1, float("nan"), float("inf")])
def test_lease_expiry_sql_rejects_non_positive_or_non_finite(bad) -> None:
    from mnemos.persistence.mysql import _lease_expiry_sql

    with pytest.raises(ValueError):
        _lease_expiry_sql(bad)


def test_lease_expiry_sql_keeps_a_sub_microsecond_lease_alive() -> None:
    from mnemos.persistence.mysql import _lease_expiry_sql

    assert "INTERVAL 1 MICROSECOND" in _lease_expiry_sql(1e-9)
