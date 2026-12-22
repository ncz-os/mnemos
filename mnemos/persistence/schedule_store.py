"""SQL repository core of the PINAKES scheduler schedule store.

This is the database-backed implementation of the
:class:`~mnemos.workers.pinakes_scheduler.ScheduleStore` protocol: the
scheduler's run history (last run per schedule key, consecutive failure
count), its daily token ledger, its due-window claims with lease fencing,
and its bounded audit trail of scheduling decisions. All six engine facades
expose the repository through ``backend.schedule_store`` so one scheduler
process behaves identically on SQLite, PostgreSQL, MySQL, MariaDB, Oracle
and Db2.

Contract rules (docs/design/PINAKES_LIFECYCLE.md § 5 and § 7 step 5;
docs/design/MORPHEUS_SCHEDULED_RUNS.md § 5–6):

* **Every method takes the caller's transaction.** The repository never
  opens its own connection or transaction; callers pass the transaction
  from ``backend.transactional()`` so a claim, a run record and an audit
  entry share one commit.
* **Instants are caller arguments** in canonical UTC text
  (``YYYY-MM-DDTHH:MM:SS.ffffffZ``), the same form the source-intake
  contract pins: with one fixed-width spelling, text comparison IS instant
  comparison on every engine.
* **Unique keys are database fences.** ``schedule_key`` is unique in the
  history table and ``due_window_key`` is unique in the claims table, so a
  duplicate claim loses on the database's own unique index rather than in a
  check-then-write window.
* **Fenced writes.** Renewal requires the live claim's owner and fencing
  token; a stale holder's UPDATE matches zero rows and is refused with
  :class:`ScheduleClaimLost` rather than recorded.
* **Bounded audit.** ``log_decision`` inserts one decision row
  (``operation_id`` unique — repeated delivery is idempotent) and prunes
  rows older than ``audit_retention_days`` in the same call.

SQL renders through per-engine ops seams: SQLite and PostgreSQL share this
module, the MySQL family renders from ``mnemos/persistence/mysql.py`` and
Oracle and Db2 from ``mnemos/persistence/schedule_oracle.py``.
"""

from __future__ import annotations

import contextlib
from abc import abstractmethod
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.persistence.base import ScheduleStoreRepository as ScheduleStoreRepository
from mnemos.persistence.base import Transaction

#: The tables.
SCHEDULE_HISTORY_TABLE = "pinakes_schedule_history"
SCHEDULE_TOKENS_TABLE = "pinakes_schedule_tokens"
SCHEDULE_CLAIMS_TABLE = "pinakes_schedule_claims"
SCHEDULE_AUDIT_TABLE = "pinakes_schedule_audit"

HISTORY_COLUMNS = ("schedule_key", "last_run_at", "consecutive_failures")
TOKENS_COLUMNS = ("ledger_day", "tokens_used")
CLAIMS_COLUMNS = (
    "due_window_key",
    "schedule_key",
    "namespace",
    "owner",
    "fencing_token",
    "lease_expires_at",
    "claimed_at",
)
AUDIT_COLUMNS = ("operation_id", "decision", "schedule_key", "namespace", "reason", "recorded_at")

_SELECT_HISTORY_COLUMNS = ", ".join(HISTORY_COLUMNS)
_SELECT_CLAIMS_COLUMNS = ", ".join(CLAIMS_COLUMNS)
_SELECT_AUDIT_COLUMNS = ", ".join(AUDIT_COLUMNS)

#: Upper bounds on the identifier strings.
SCHEDULE_KEY_MAX_BYTES = 128
NAMESPACE_MAX_BYTES = 128
OWNER_MAX_BYTES = 128
REASON_MAX_BYTES = 256
SCHEDULE_AUDIT_MAX_LIMIT = 1000
SCHEDULE_FAILURE_COUNT_MAX = 2**31 - 1
SCHEDULE_TOKENS_MAX = 2**31 - 1

_TIMESTAMP_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")

_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    SCHEDULE_HISTORY_TABLE: HISTORY_COLUMNS,
    SCHEDULE_TOKENS_TABLE: TOKENS_COLUMNS,
    SCHEDULE_CLAIMS_TABLE: CLAIMS_COLUMNS,
    SCHEDULE_AUDIT_TABLE: AUDIT_COLUMNS,
}


class ScheduleStoreError(Exception):
    """Base of the typed schedule-store errors."""


class ScheduleStoreInvalid(ScheduleStoreError):
    """An argument is malformed; never echoes the rejected value."""


class ScheduleClaimLost(ScheduleStoreError):
    """A fenced write matched no live claim (renewal or completion by a
    stale holder)."""


def _ss_exact(value: Any, expected: type, field_name: str) -> None:
    if type(value) is not expected:
        raise ScheduleStoreInvalid(f"{field_name} must be exactly {expected.__name__}")


def _ss_text(value: Any, field_name: str, max_bytes: int) -> str:
    _ss_exact(value, str, field_name)
    if not value.strip():
        raise ScheduleStoreInvalid(f"{field_name} must not be blank")
    if "\x00" in value:
        raise ScheduleStoreInvalid(f"{field_name} must not contain a NUL")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise ScheduleStoreInvalid(f"{field_name} must be UTF-8 encodable") from exc
    if size > max_bytes:
        raise ScheduleStoreInvalid(f"{field_name} must not exceed {max_bytes} bytes")
    return value


def _ss_timestamp(value: Any, field_name: str) -> str:
    _ss_exact(value, str, field_name)
    if not _TIMESTAMP_RE.fullmatch(value):
        raise ScheduleStoreInvalid(f"{field_name} must be 'YYYY-MM-DDTHH:MM:SS.ffffffZ' (UTC, Z suffix)")
    return value


def _ss_int(value: Any, field_name: str, *, minimum: int, maximum: int) -> int:
    _ss_exact(value, int, field_name)
    if value < minimum or value > maximum:
        raise ScheduleStoreInvalid(f"{field_name} must be between {minimum} and {maximum}")
    return value


def schedule_key_of(task_name: str, namespace: str) -> str:
    """The stable schedule key: ``task:namespace``."""
    return f"{_ss_text(task_name, 'task_name', 64)}:{_ss_text(namespace, 'namespace', NAMESPACE_MAX_BYTES)}"


def due_window_key_of(task_name: str, namespace: str, window_start: str) -> str:
    """The unique due-window key for one schedule key and window start."""
    return f"{schedule_key_of(task_name, namespace)}:{_ss_timestamp(window_start, 'window_start')}"


def ledger_day_of(now: datetime) -> str:
    """The UTC calendar day of an aware datetime, canonical form."""
    _ss_exact(now, datetime, "now")
    if now.tzinfo is None or now.utcoffset() is None:
        raise ScheduleStoreInvalid("now must be timezone-aware")
    return now.astimezone(timezone.utc).strftime("%Y-%m-%dT00:00:00.000000Z")


def canonical_instant(moment: datetime) -> str:
    """Render an aware datetime in the one canonical instant form."""
    _ss_exact(moment, datetime, "moment")
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ScheduleStoreInvalid("moment must be timezone-aware")
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class ScheduleHistoryRow:
    schedule_key: str
    last_run_at: str | None
    consecutive_failures: int


@dataclass(frozen=True)
class ScheduleClaim:
    due_window_key: str
    schedule_key: str
    namespace: str
    owner: str
    fencing_token: int
    lease_expires_at: str
    claimed_at: str


@dataclass(frozen=True)
class ScheduleAuditRow:
    operation_id: str
    decision: str
    schedule_key: str
    namespace: str
    reason: str | None
    recorded_at: str


class SqlScheduleStoreRepository(ScheduleStoreRepository):
    """Engine-neutral SQL core over a per-engine ops seam.

    Subclasses supply :meth:`_ops` (the transaction plus its dialect),
    :meth:`_call_scope` (the scope a handle-less call runs in) and
    :meth:`_insert_first` (the engine's conflict-safe insert). Everything
    else — validation, fences, pruning, typed records — is shared, so an
    engine joining the suite cannot drift from the reference semantics.
    """

    def __init__(self, *, audit_retention_days: int = 30) -> None:
        self._audit_retention_days = _ss_int(audit_retention_days, "audit_retention_days", minimum=1, maximum=3650)
        self._clock: datetime | None = None

    def set_clock(self, clock: datetime) -> None:
        """Inject the clock seam used by the prune sweep in :meth:`log_decision`."""
        _ss_exact(clock, datetime, "clock")
        self._clock = clock

    # -- the seam subclasses supply -------------------------------------------

    @abstractmethod
    def _ops(self, tx: Transaction) -> Any:  # pragma: no cover - abstract seam
        raise NotImplementedError

    @contextlib.asynccontextmanager
    @abstractmethod
    async def _call_scope(self):
        """Open the scope a handle-less call runs in (pool-backed engines)."""
        raise NotImplementedError
        yield  # pragma: no cover - keeps the manager shape

    @abstractmethod
    async def _insert_first(self, ops: Any, params: dict[str, Any], *, table: str) -> bool:
        """Conflict-safe insert of one row; False when the unique key exists."""
        raise NotImplementedError

    @abstractmethod
    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        """Atomic upsert for the token ledger (engine-specific)."""
        raise NotImplementedError

    @staticmethod
    def _ok_flag(ok: bool) -> int:
        """The 1/0 flag the upsert CASE reads: 1 means the run succeeded."""
        return 1 if ok else 0

    @contextlib.asynccontextmanager
    async def _call(self, tx: Transaction | None):
        """The scope one call runs in.

        A caller's handle is its own scope and is left untouched. A
        handle-less call gets one from the engine, which opens a
        transaction, yields the handle, and commits it when the call
        returns — so the whole call is one atomic unit and no later caller
        inherits a half-written state.
        """
        if tx is not None:
            yield self._ops(tx)
            return
        async with self._call_scope() as ops:
            yield ops

    # -- run history ------------------------------------------------------------

    async def history_row(self, tx: Transaction | None, *, schedule_key: str) -> ScheduleHistoryRow | None:
        schedule_key = _ss_text(schedule_key, "schedule_key", SCHEDULE_KEY_MAX_BYTES)
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT {_SELECT_HISTORY_COLUMNS} FROM {SCHEDULE_HISTORY_TABLE} WHERE schedule_key = ?",
                schedule_key,
            )
            return self._history_from_row(row) if row is not None else None

    async def record_run(
        self,
        tx: Transaction | None,
        *,
        schedule_key: str,
        last_run_at: str,
        ok: bool,
    ) -> None:
        schedule_key = _ss_text(schedule_key, "schedule_key", SCHEDULE_KEY_MAX_BYTES)
        last_run_at = _ss_timestamp(last_run_at, "last_run_at")
        _ss_exact(ok, bool, "ok")
        async with self._call(tx) as ops:
            await self._upsert_run(ops, schedule_key, last_run_at, ok)

    @abstractmethod
    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        """Atomic upsert for run history (engine-specific)."""
        raise NotImplementedError

    # -- daily token ledger -------------------------------------------------------

    async def tokens_today(self, tx: Transaction | None, *, ledger_day: str) -> int:
        ledger_day = _ss_timestamp(ledger_day, "ledger_day")
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT tokens_used FROM {SCHEDULE_TOKENS_TABLE} WHERE ledger_day = ?",
                ledger_day,
            )
            return int(row["tokens_used"] or 0) if row is not None else 0

    async def add_tokens(self, tx: Transaction | None, *, ledger_day: str, tokens: int) -> int:
        ledger_day = _ss_timestamp(ledger_day, "ledger_day")
        tokens = _ss_int(tokens, "tokens", minimum=0, maximum=SCHEDULE_TOKENS_MAX)
        async with self._call(tx) as ops:
            # Upsert: insert with initial tokens, or increment if exists.
            # Use engine-specific upsert SQL; fall back to insert-or-update loop.
            await self._upsert_tokens(ops, ledger_day, tokens)
            row = await ops.fetchone(
                f"SELECT tokens_used FROM {SCHEDULE_TOKENS_TABLE} WHERE ledger_day = ?",
                ledger_day,
            )
            return int(row["tokens_used"] or 0) if row is not None else 0

    async def _add_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        await ops.execute(
            f"UPDATE {SCHEDULE_TOKENS_TABLE} SET tokens_used = tokens_used + ? WHERE ledger_day = ?",
            tokens,
            ledger_day,
        )

    def _assert_widths(
        self,
        *,
        schedule_key: str | None = None,
        namespace: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
        due_window_key: str | None = None,
        operation_id: str | None = None,
        instant: str | None = None,
        instant_claim_instants: tuple[str | None, ...] = (),
    ) -> None:
        """Refuse text wider than one engine's column bound (ValueError,
        never echoing the value). Engines whose DDL is narrower than the
        canonical contract limit override this."""
        from mnemos.persistence.schedule_ops import (
            INSTANT_MAX_CHARS,
            KEY_MAX_CHARS,
            NAMESPACE_MAX_CHARS,
            OWNER_MAX_CHARS,
            REASON_MAX_CHARS,
        )

        for name, value, limit in (
            ("schedule_key", schedule_key, KEY_MAX_CHARS),
            ("due_window_key", due_window_key, KEY_MAX_CHARS),
            ("operation_id", operation_id, KEY_MAX_CHARS),
            ("namespace", namespace, NAMESPACE_MAX_CHARS),
            ("owner", owner, OWNER_MAX_CHARS),
            ("reason", reason, REASON_MAX_CHARS),
            ("instant", instant, INSTANT_MAX_CHARS),
            *[(f"instant[{index}]", value, INSTANT_MAX_CHARS) for index, value in enumerate(instant_claim_instants)],
        ):
            if isinstance(value, str) and len(value) > limit:
                raise ValueError(f"{name} must not exceed {limit} characters on this engine")

    # -- due-window claims ---------------------------------------------------------

    async def claim(
        self,
        tx: Transaction | None,
        *,
        due_window_key: str,
        schedule_key: str,
        namespace: str,
        owner: str,
        fencing_token: int,
        lease_expires_at: str,
        claimed_at: str,
    ) -> ScheduleClaim | None:
        due_window_key = _ss_text(due_window_key, "due_window_key", SCHEDULE_KEY_MAX_BYTES)
        schedule_key = _ss_text(schedule_key, "schedule_key", SCHEDULE_KEY_MAX_BYTES)
        namespace = _ss_text(namespace, "namespace", NAMESPACE_MAX_BYTES)
        owner = _ss_text(owner, "owner", OWNER_MAX_BYTES)
        fencing_token = _ss_int(fencing_token, "fencing_token", minimum=1, maximum=2**62 - 1)
        lease_expires_at = _ss_timestamp(lease_expires_at, "lease_expires_at")
        claimed_at = _ss_timestamp(claimed_at, "claimed_at")
        async with self._call(tx) as ops:
            inserted = await self._insert_first(
                ops,
                {
                    "due_window_key": due_window_key,
                    "schedule_key": schedule_key,
                    "namespace": namespace,
                    "owner": owner,
                    "fencing_token": fencing_token,
                    "lease_expires_at": lease_expires_at,
                    "claimed_at": claimed_at,
                },
                table=SCHEDULE_CLAIMS_TABLE,
            )
            if not inserted:
                return None
            row = await ops.fetchone(
                f"SELECT {_SELECT_CLAIMS_COLUMNS} FROM {SCHEDULE_CLAIMS_TABLE} WHERE due_window_key = ?",
                due_window_key,
            )
            if row is None:  # pragma: no cover - the conflict-free insert implies the row
                raise ScheduleStoreError("the claim row vanished between the insert and the read-back")
            return self._claim_from_row(row)

    async def claim_live(self, tx: Transaction | None, *, due_window_key: str) -> ScheduleClaim | None:
        due_window_key = _ss_text(due_window_key, "due_window_key", SCHEDULE_KEY_MAX_BYTES)
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT {_SELECT_CLAIMS_COLUMNS} FROM {SCHEDULE_CLAIMS_TABLE} WHERE due_window_key = ?",
                due_window_key,
            )
            return self._claim_from_row(row) if row is not None else None

    async def renew_lease(
        self,
        tx: Transaction | None,
        *,
        due_window_key: str,
        owner: str,
        fencing_token: int,
        lease_expires_at: str,
    ) -> bool:
        due_window_key = _ss_text(due_window_key, "due_window_key", SCHEDULE_KEY_MAX_BYTES)
        owner = _ss_text(owner, "owner", OWNER_MAX_BYTES)
        fencing_token = _ss_int(fencing_token, "fencing_token", minimum=1, maximum=2**62 - 1)
        lease_expires_at = _ss_timestamp(lease_expires_at, "lease_expires_at")
        async with self._call(tx) as ops:
            updated = await ops.execute(
                f"UPDATE {SCHEDULE_CLAIMS_TABLE} SET lease_expires_at = ?"
                " WHERE due_window_key = ? AND owner = ? AND fencing_token = ?",
                lease_expires_at,
                due_window_key,
                owner,
                fencing_token,
            )
        if updated:
            return True
        raise ScheduleClaimLost("no live claim matches the owner and fencing token")

    async def complete_claim(
        self,
        tx: Transaction | None,
        *,
        due_window_key: str,
        owner: str,
        fencing_token: int,
    ) -> bool:
        due_window_key = _ss_text(due_window_key, "due_window_key", SCHEDULE_KEY_MAX_BYTES)
        owner = _ss_text(owner, "owner", OWNER_MAX_BYTES)
        fencing_token = _ss_int(fencing_token, "fencing_token", minimum=1, maximum=2**62 - 1)
        async with self._call(tx) as ops:
            updated = await ops.execute(
                f"DELETE FROM {SCHEDULE_CLAIMS_TABLE} WHERE due_window_key = ? AND owner = ? AND fencing_token = ?",
                due_window_key,
                owner,
                fencing_token,
            )
        return bool(updated)

    async def release_expired_claims(self, tx: Transaction | None, *, before: str, limit: int) -> int:
        before = _ss_timestamp(before, "before")
        limit = _ss_int(limit, "limit", minimum=1, maximum=1000)
        async with self._call(tx) as ops:
            expired = await ops.fetchall(
                f"SELECT due_window_key FROM {SCHEDULE_CLAIMS_TABLE}"
                " WHERE lease_expires_at < ? ORDER BY lease_expires_at ASC, due_window_key ASC LIMIT ?",
                before,
                limit,
            )
            removed = 0
            for row in expired:
                deleted = await ops.execute(
                    f"DELETE FROM {SCHEDULE_CLAIMS_TABLE} WHERE due_window_key = ? AND lease_expires_at < ?",
                    row["due_window_key"],
                    before,
                )
                removed += int(deleted) if isinstance(deleted, int) else 0
            return removed

    # -- audit ------------------------------------------------------------------

    async def log_decision(
        self,
        tx: Transaction | None,
        *,
        operation_id: str,
        decision: str,
        schedule_key: str,
        namespace: str,
        reason: str | None,
        recorded_at: str,
    ) -> None:
        operation_id = _ss_text(operation_id, "operation_id", SCHEDULE_KEY_MAX_BYTES)
        decision = _ss_text(decision, "decision", 64)
        schedule_key = _ss_text(schedule_key, "schedule_key", SCHEDULE_KEY_MAX_BYTES)
        namespace = _ss_text(namespace, "namespace", NAMESPACE_MAX_BYTES)
        if reason is not None:
            reason = _ss_text(reason, "reason", REASON_MAX_BYTES)
        recorded_at = _ss_timestamp(recorded_at, "recorded_at")
        async with self._call(tx) as ops:
            await self._insert_first(
                ops,
                {
                    "operation_id": operation_id,
                    "decision": decision,
                    "schedule_key": schedule_key,
                    "namespace": namespace,
                    "reason": reason,
                    "recorded_at": recorded_at,
                },
                table=SCHEDULE_AUDIT_TABLE,
            )
            now = self._clock if self._clock is not None else datetime.now(timezone.utc)
            cutoff = canonical_instant(now - timedelta(days=self._audit_retention_days))
            await ops.execute(f"DELETE FROM {SCHEDULE_AUDIT_TABLE} WHERE recorded_at < ?", cutoff)

    async def audit_trail(self, tx: Transaction | None, *, limit: int = 100) -> list[ScheduleAuditRow]:
        limit = _ss_int(limit, "limit", minimum=1, maximum=SCHEDULE_AUDIT_MAX_LIMIT)
        async with self._call(tx) as ops:
            rows = await ops.fetchall(
                f"SELECT {_SELECT_AUDIT_COLUMNS} FROM {SCHEDULE_AUDIT_TABLE}"
                " ORDER BY recorded_at DESC, operation_id ASC LIMIT ?",
                limit,
            )
            return [self._audit_from_row(row) for row in rows]

    # -- plumbing -----------------------------------------------------------------

    @staticmethod
    def _history_from_row(row: dict[str, Any]) -> ScheduleHistoryRow:
        return ScheduleHistoryRow(
            schedule_key=row["schedule_key"],
            last_run_at=row["last_run_at"],
            consecutive_failures=int(row["consecutive_failures"] or 0),
        )

    @staticmethod
    def _claim_from_row(row: dict[str, Any]) -> ScheduleClaim:
        return ScheduleClaim(
            due_window_key=row["due_window_key"],
            schedule_key=row["schedule_key"],
            namespace=row["namespace"],
            owner=row["owner"],
            fencing_token=int(row["fencing_token"]),
            lease_expires_at=row["lease_expires_at"],
            claimed_at=row["claimed_at"],
        )

    @staticmethod
    def _audit_from_row(row: dict[str, Any]) -> ScheduleAuditRow:
        return ScheduleAuditRow(
            operation_id=row["operation_id"],
            decision=row["decision"],
            schedule_key=row["schedule_key"],
            namespace=row["namespace"],
            reason=row["reason"],
            recorded_at=row["recorded_at"],
        )


class SqliteScheduleStoreRepository(SqlScheduleStoreRepository):
    """SQLite rendering: ``INSERT OR IGNORE`` conflict fences, bound
    parameters, canonical UTC text instants."""

    def __init__(self, backend: Any, **kwargs: int) -> None:
        super().__init__(**kwargs)
        self._backend = backend

    def _ops(self, tx: Transaction) -> Any:
        from mnemos.persistence.schedule_ops import SqliteScheduleOps

        conn = getattr(tx, "conn", None)
        if conn is None:
            raise ScheduleStoreError("the schedule store needs an open transaction")
        return SqliteScheduleOps(conn)

    @contextlib.asynccontextmanager
    async def _call_scope(self):
        from mnemos.persistence.schedule_ops import SqliteScheduleOps
        from mnemos.persistence.sqlite import _execute, SqliteTransaction

        async with self._backend._lock:
            await self._backend.open()
            assert self._backend._conn is not None
            await _execute(self._backend._conn, "BEGIN IMMEDIATE")
            tx = SqliteTransaction(self._backend._conn)
            try:
                yield SqliteScheduleOps(tx.conn)
            except BaseException:
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()

    def _assert_widths(
        self,
        *,
        schedule_key: str | None = None,
        namespace: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
        due_window_key: str | None = None,
        operation_id: str | None = None,
        instant: str | None = None,
        instant_claim_instants: tuple[str | None, ...] = (),
    ) -> None:
        """SQLite TEXT columns accept any length; the caller's validator
        already bounds them by bytes. No extra width guard here."""
        return None

    async def _insert_first(self, ops: Any, params: dict[str, Any], *, table: str) -> bool:
        from mnemos.persistence.schedule_ops import INSERT_FIRST_SQL

        columns = _TABLE_COLUMNS[table]
        self._assert_widths(
            schedule_key=params.get("schedule_key"),
            due_window_key=params.get("due_window_key"),
            operation_id=params.get("operation_id"),
            namespace=params.get("namespace"),
            owner=params.get("owner"),
            reason=params.get("reason"),
            instant=params.get("last_run_at"),
            instant_claim_instants=(params.get("lease_expires_at"), params.get("claimed_at")),
        )
        return bool(await ops.execute(INSERT_FIRST_SQL[table], *(params[column] for column in columns)))

    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_TOKENS_SQL

        self._assert_widths(instant=ledger_day)
        await ops.execute(UPSERT_TOKENS_SQL, ledger_day, tokens, tokens)

    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_RUN_SQL

        self._assert_widths(schedule_key=schedule_key, instant=last_run_at)
        # Four parameters match the four placeholders: key, last_run_at,
        # initial failures, and the 1/0 CASE flag.
        initial_failures = 0 if ok else 1
        await ops.execute(
            UPSERT_RUN_SQL,
            schedule_key,
            last_run_at,
            initial_failures,
            self._ok_flag(ok),
        )


class PostgresScheduleStoreRepository(SqlScheduleStoreRepository):
    """PostgreSQL rendering: asyncpg ``$n`` markers and command-tag row
    counts on ``ON CONFLICT DO NOTHING`` inserts."""

    def __init__(self, pool: Any, **kwargs: int) -> None:
        super().__init__(**kwargs)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        from mnemos.persistence.schedule_ops import PostgresScheduleOps

        conn = getattr(tx, "conn", None)
        if conn is None:
            raise ScheduleStoreError("the schedule store needs an open transaction")
        return PostgresScheduleOps(conn)

    @contextlib.asynccontextmanager
    async def _call_scope(self):
        from mnemos.persistence.agent_identity_sql import PoolConnectionHandle
        from mnemos.persistence.schedule_ops import PostgresScheduleOps

        async with PoolConnectionHandle(self._pool) as handle:
            async with handle.conn.transaction():
                yield PostgresScheduleOps(handle.conn)

    async def _insert_first(self, ops: Any, params: dict[str, Any], *, table: str) -> bool:
        from mnemos.persistence.schedule_ops import INSERT_FIRST_SQL_PG
        from mnemos.persistence.source_intake_sql import _command_tag_row_count

        columns = _TABLE_COLUMNS[table]
        status = await ops.conn.execute(INSERT_FIRST_SQL_PG[table], *(params[column] for column in columns))
        return _command_tag_row_count(status) > 0

    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_TOKENS_SQL_PG

        self._assert_widths(instant=ledger_day)
        await ops.conn.execute(UPSERT_TOKENS_SQL_PG, ledger_day, tokens, tokens)

    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_RUN_SQL_PG

        self._assert_widths(schedule_key=schedule_key, instant=last_run_at)
        # Four parameters match the four placeholders in template order:
        # key, last_run_at, initial failures, and the 1/0 CASE flag.
        initial_failures = 0 if ok else 1
        await ops.conn.execute(
            UPSERT_RUN_SQL_PG,
            schedule_key,
            last_run_at,
            initial_failures,
            self._ok_flag(ok),
        )
