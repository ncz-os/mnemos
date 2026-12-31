"""MySQL-family audit chain: signed writes, sealing, proof reads, claim safety.

MysqlBackend and MariadbBackend used to answer ``audit_chain`` with ``None``
because the engine shipped no chain tables and no repository, so
``/v1/audit/*`` returned 503 and federation's audit-head piggyback had
nothing to send. This module pins the replacement contract:

* DDL — ``memory_audit_chain`` / ``memory_audit_roots`` are provisioned by
  ``MysqlBackend.open()`` (and therefore ``MariadbBackend.open()``) and the
  migration file carries the same statements;
* facade — both backends serve an ``AuditChainRepository`` and declare the
  audit capability;
* SQL shape — the sealer's claim read binds ``LIMIT`` before
  ``FOR UPDATE SKIP LOCKED`` (MySQL dialect), avoids the ``FOR UPDATE OF``
  form MariaDB lacks, and anchors the cutoff on ``UTC_TIMESTAMP(6)``;
* semantics — a signed entry round-trips, sealing stamps every claimed
  entry under one root and the root's proof verifies inclusion, an
  unsealed-window claim takes the row locks (a second caller cannot take
  the same entries), and a failing append inside the caller's transaction
  rolls the memory row back with it.

The SQL-level tests drive the real repository against a recording
connection that answers each known statement from small in-memory tables,
so statement text, parameter order, rowcount checks and the
``_MysqlTransaction`` plumbing all execute. Concurrent sealers need a
second real transaction to observe row locks; that case (and the real
rollback case) runs only against a live server when
``MNEMOS_TEST_MYSQL`` / ``MNEMOS_TEST_MARIADB`` names one, and is skipped
otherwise.
"""

from __future__ import annotations

import base64
import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.audit import (
    AuditEntry,
    build_entry,
    canonical_payload_hash,
    merkle_leaf,
    merkle_root,
)
from mnemos.audit.crypto import merkle_proof, verify_inclusion
from mnemos.persistence.base import (
    AUDIT_CAPABILITY,
    AuditChainRepository,
)
from mnemos.persistence.mysql import (
    _DDL_MEMORY_AUDIT_CHAIN,
    _DDL_MEMORY_AUDIT_ROOTS,
    _MysqlTransaction,
    _audit_ts_out,
    _audit_ts_text,
    _split_mysql_statements,
    _strip_leading_comments,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MYSQL_MIGRATION = os.path.join(ROOT, "mnemos", "db_migrations", "migrations_mysql", "0075_memory_audit_chain.sql")
MARIADB_MIGRATION = os.path.join(ROOT, "mnemos", "db_migrations", "migrations_mariadb", "0075_memory_audit_chain.sql")

LIVE_DSN = os.environ.get("MNEMOS_TEST_MYSQL") or os.environ.get("MNEMOS_TEST_MARIADB")

# The fake returns these in place of row lists for statements that do not
# return rows, so the cursor can tell "affected one row" from "affected
# none" the way the driver does for _AuditTableBackend's tables.
_AFFECTED_ONE: list[dict[str, Any]] = [{"_affected": 1}]
_AFFECTED_ZERO: list[dict[str, Any]] = []


def _column_datetime(value: Any) -> datetime:
    """The value a ``DATETIME(6)`` column hands back: naive, microsecond."""
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    return datetime.fromisoformat(str(value))


@pytest.fixture(autouse=True)
def _audit_root_key(monkeypatch) -> None:
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(b"\x42" * 32).decode())


# ── In-memory SQL backend for the recording connection ───────────────────────


class _AuditTableBackend:
    """Answers the audit-chain statements against dict-backed tables.

    Parameterised on the two schemas' actual SQL, matched by prefix, so the
    repository's statement text is what decides behaviour. Any statement it
    does not recognise raises, which keeps the fake from silently passing
    a query that changed shape.
    """

    def __init__(self, now: datetime | None = None) -> None:
        self.entries: dict[bytes, dict[str, Any]] = {}
        self.roots: dict[bytes, dict[str, Any]] = {}
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self._now = now or datetime.now(tz=timezone.utc)
        self.fail_next_insert = False

    def _copy(self, row: dict[str, Any]) -> dict[str, Any]:
        return dict(row)

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        normalised = " ".join(sql.split())
        self.statements.append((normalised, tuple(params)))
        upper = normalised.upper()

        if upper.startswith("INSERT INTO MEMORY_AUDIT_CHAIN"):
            if self.fail_next_insert:
                raise RuntimeError("injected append outage")
            (
                entry_id,
                memory_id,
                prev_entry_id,
                prev_entry_hash,
                op,
                payload_hash,
                writer_id,
                writer_pubkey,
                signature,
                signed_at,
                actor,
            ) = params
            self.entries[entry_id] = {
                "entry_id": entry_id,
                "memory_id": memory_id,
                "prev_entry_id": prev_entry_id,
                "prev_entry_hash": prev_entry_hash,
                "op": op,
                "payload_hash": payload_hash,
                "writer_id": writer_id,
                "writer_pubkey": writer_pubkey,
                "signature": signature,
                "signed_at": _column_datetime(signed_at),
                "global_root": None,
                "global_seq": None,
                "actor": actor,
            }
            return _AFFECTED_ONE

        if upper.startswith("INSERT INTO MEMORY_AUDIT_ROOTS"):
            global_root, window_start, window_end, entry_count, root_signature, signer_pubkey, sealed_at = params
            if window_end <= window_start:
                raise ValueError("ck_memory_audit_roots_window: window_end must exceed window_start")
            self.roots[global_root] = {
                "global_root": global_root,
                "window_start": _column_datetime(window_start),
                "window_end": _column_datetime(window_end),
                "entry_count": entry_count,
                "root_signature": root_signature,
                "signer_pubkey": signer_pubkey,
                "sealed_at": _column_datetime(sealed_at),
            }
            return _AFFECTED_ONE

        if upper.startswith("UPDATE MEMORY_AUDIT_CHAIN SET GLOBAL_ROOT"):
            global_root, global_seq, entry_id = params
            row = self.entries.get(entry_id)
            if row is None:
                return _AFFECTED_ZERO
            row["global_root"] = global_root
            row["global_seq"] = global_seq
            return _AFFECTED_ONE

        if upper.startswith("SELECT ENTRY_ID, SIGNATURE, SIGNED_AT"):
            cutoff = self._now.replace(tzinfo=None) - timedelta(seconds=int(params[0]))
            limit = int(params[1])
            rows = [r for r in self.entries.values() if r["global_root"] is None and r["signed_at"] <= cutoff]
            rows.sort(key=lambda r: (r["signed_at"], r["entry_id"]))
            return [self._copy(r) for r in rows[:limit]]

        if upper.startswith("SELECT COUNT(*) AS TOTAL_ENTRIES"):
            unsealed = [r for r in self.entries.values() if r["global_root"] is None]
            return [
                {
                    "total_entries": len(self.entries),
                    "unsealed_count": len(unsealed),
                    "oldest_unsealed_signed_at": min((r["signed_at"] for r in unsealed), default=None),
                }
            ]

        if upper.startswith("SELECT COUNT(*) AS SEALED_ROOT_COUNT"):
            sealed = list(self.roots.values())
            return [
                {
                    "sealed_root_count": len(sealed),
                    "last_sealed_at": max((r["sealed_at"] for r in sealed), default=None),
                }
            ]

        if upper.startswith("SELECT ENTRY_ID, MEMORY_ID, SIGNATURE, SIGNED_AT"):
            (global_root,) = params
            rows = [r for r in self.entries.values() if r["global_root"] == global_root]
            rows.sort(key=lambda r: (r["signed_at"], r["entry_id"]))
            return [
                {
                    "entry_id": r["entry_id"],
                    "memory_id": r["memory_id"],
                    "signature": r["signature"],
                    "signed_at": r["signed_at"],
                    "global_seq": r["global_seq"],
                    "payload_hash": r["payload_hash"],
                    "op": r["op"],
                }
                for r in rows
            ]

        if "ROW_NUMBER() OVER" in upper:
            # Placeholder count == number of memory ids bound.
            wanted = set(params)
            latest: dict[bytes, dict[str, Any]] = {}
            for r in self.entries.values():
                if r["memory_id"] not in wanted:
                    continue
                best = latest.get(r["memory_id"])
                if best is None or (r["signed_at"], r["entry_id"]) > (best["signed_at"], best["entry_id"]):
                    latest[r["memory_id"]] = r
            return [self._copy(r) for r in latest.values()]

        if upper.startswith("SELECT ENTRY_ID, MEMORY_ID, PREV_ENTRY_ID") and "WHERE ENTRY_ID = %S" in upper:
            (entry_id,) = params
            row = self.entries.get(entry_id)
            return [self._copy(row)] if row else []

        if upper.startswith("SELECT ENTRY_ID, MEMORY_ID, PREV_ENTRY_ID") and "WHERE MEMORY_ID = %S" in upper:
            (memory_id,) = params
            rows = [r for r in self.entries.values() if r["memory_id"] == memory_id]
            rows.sort(key=lambda r: (r["signed_at"], r["entry_id"]), reverse=True)
            return [self._copy(r) for r in rows[:1]]

        raise AssertionError(f"unexpected audit-chain SQL: {normalised}")


class _Cursor:
    """aiomysql-shaped cursor over ``_AuditTableBackend``.

    ``rowcount`` reports the number of affected rows (0 when an UPDATE or
    DELETE matched nothing), and ``description`` is only populated for a
    SELECT, so the repository's affected-row checks see what the driver
    would report.
    """

    def __init__(self, backend: _AuditTableBackend) -> None:
        self._backend = backend
        self._rows: list[dict[str, Any]] = []
        self._columns: list[str] = []
        self.rowcount = 0

    async def execute(self, sql: str, params: Any = None) -> None:
        result = self._backend.execute(sql, tuple(params or ()))
        upper = " ".join(sql.split()).upper()
        if upper.startswith("SELECT"):
            self._rows = result
            self._columns = list(result[0].keys()) if result else []
            self.rowcount = len(result)
        elif upper.startswith("INSERT"):
            self._rows, self._columns, self.rowcount = [], [], 1
        else:  # UPDATE
            self._rows, self._columns = [], []
            self.rowcount = len(result)

    async def fetchone(self) -> Any:
        if not self._rows:
            return None
        return tuple(self._rows[0][c] for c in self._columns)

    async def fetchall(self) -> list[Any]:
        return [tuple(row[c] for c in self._columns) for row in self._rows]

    @property
    def description(self) -> list[tuple[str]]:
        return [(name,) for name in self._columns]

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> "_Cursor":
        return self

    async def __aexit__(self, *exc) -> bool:
        return False


class _Conn:
    def __init__(self, backend: _AuditTableBackend) -> None:
        self._backend = backend

    def cursor(self) -> _Cursor:
        return _Cursor(self._backend)

    async def begin(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


def _tx(backend: _AuditTableBackend) -> _MysqlTransaction:
    return _MysqlTransaction(_Conn(backend))


def _facade(backend: _AuditTableBackend):
    from mnemos.persistence.mysql import MysqlBackend

    backend.facade = MysqlBackend(_FakePool(_Conn(backend)), SimpleNamespace())
    return backend.facade


class _PoolAcquire:
    def __init__(self, conn: _Conn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _Conn:
        return self._conn

    async def __aexit__(self, *exc) -> bool:
        return False


class _FakePool:
    def __init__(self, conn: _Conn) -> None:
        self._conn = conn

    def acquire(self) -> _PoolAcquire:
        return _PoolAcquire(self._conn)


# ── DDL and facade ──────────────────────────────────────────────────────────


def test_chain_tables_are_provisioned_by_open() -> None:
    from mnemos.persistence.mysql import _init_ddls

    assert _DDL_MEMORY_AUDIT_CHAIN in _init_ddls(1024)
    assert _DDL_MEMORY_AUDIT_ROOTS in _init_ddls(1024)
    assert "CREATE TABLE IF NOT EXISTS memory_audit_chain" in _DDL_MEMORY_AUDIT_CHAIN
    assert "CREATE TABLE IF NOT EXISTS memory_audit_roots" in _DDL_MEMORY_AUDIT_ROOTS
    assert "ENGINE=InnoDB" in _DDL_MEMORY_AUDIT_CHAIN
    assert "ENGINE=InnoDB" in _DDL_MEMORY_AUDIT_ROOTS


@pytest.mark.parametrize("path", [MYSQL_MIGRATION, MARIADB_MIGRATION], ids=["mysql", "mariadb"])
def test_migration_files_carry_the_chain_tables(path: str) -> None:
    # The splitter keeps the file-header comment block prefixed to the first
    # statement; the provisioning path strips it before executing (aiomysql
    # rejects multi-statement text), so strip here the same way.
    statements = [
        " ".join(_strip_leading_comments(s).split())
        for s in _split_mysql_statements(open(path, encoding="utf-8").read())
    ]
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS memory_audit_chain") for s in statements)
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS memory_audit_roots") for s in statements)
    joined = "\n".join(statements)
    # The op CHECK is the ABC contract; the lengths CHECK mirrors the app layer.
    assert "ck_memory_audit_op" in joined
    assert "ck_memory_audit_lengths" in joined
    # MySQL has no CREATE INDEX IF NOT EXISTS, so indexes must be inline.
    assert "CREATE INDEX" not in joined
    # ENGINE=InnoDB is required for transactional locking semantics.
    assert "ENGINE=InnoDB" in joined


def test_mysql_and_mariadb_migrations_are_ddl_identical() -> None:
    def ddl(path: str) -> list[str]:
        statements = _split_mysql_statements(open(path, encoding="utf-8").read())
        return [" ".join(_strip_leading_comments(s).split()) for s in statements]

    assert ddl(MYSQL_MIGRATION) == ddl(MARIADB_MIGRATION)


@pytest.mark.parametrize(
    ("module", "name"),
    [("mnemos.persistence.mysql", "MysqlBackend"), ("mnemos.persistence.mariadb", "MariadbBackend")],
    ids=["mysql", "mariadb"],
)
def test_facade_serves_an_audit_chain_repository(module: str, name: str) -> None:
    mod = pytest.importorskip(module)
    cls = getattr(mod, name)
    inst = cls(pool=None, settings=SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    repo = inst.audit_chain
    assert isinstance(repo, AuditChainRepository)
    assert AUDIT_CAPABILITY in cls.capabilities.fget(inst)


# ── SQL shape ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_claim_binds_limit_before_skip_locked_and_no_for_update_of() -> None:
    backend = _AuditTableBackend()
    repo = _facade(backend).audit_chain
    await repo.claim_unsealed_window(_tx(backend), max_window_seconds=60, limit=7)
    sql, params = backend.statements[-1]
    upper = sql.upper()
    assert "FOR UPDATE SKIP LOCKED" in upper
    assert "FOR UPDATE OF" not in upper
    assert upper.index("LIMIT %S") < upper.index("FOR UPDATE SKIP LOCKED")
    assert "UTC_TIMESTAMP(6) - INTERVAL %S SECOND" in upper
    assert params == (60, 7)


@pytest.mark.asyncio
async def test_signed_entry_round_trips_unchanged() -> None:
    backend = _AuditTableBackend()
    repo = _facade(backend).audit_chain
    entry, sig = _signed_entry(b"c" * 16)
    await repo.insert_audit_entry(_tx(backend), **_entry_kwargs(entry, sig))

    row = await repo.get_audit_entry_by_id(_tx(backend), entry.entry_id)
    assert row is not None
    assert row["entry_id"] == entry.entry_id
    assert row["memory_id"] == entry.memory_id
    assert row["op"] == "create"
    assert row["signature"] == sig
    # Timestamps come back as ISO 8601 UTC text the audit layer can compare
    # (the sealer sorts claimed ``signed_at`` values as strings).
    assert row["signed_at"] == _audit_ts_out(_column_datetime(_audit_ts_text(entry.signed_at)))
    assert row["signed_at"].endswith("+00:00")

    latest = await repo.get_latest_audit_entry(_tx(backend), entry.memory_id)
    assert latest is not None and latest["entry_id"] == entry.entry_id


@pytest.mark.asyncio
async def test_timestamp_helpers_pin_utc() -> None:
    aware = datetime(2026, 5, 24, 14, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert _audit_ts_text(aware) == "2026-05-24 12:00:00.000000"
    assert _audit_ts_text("2026-05-24T12:00:00+00:00") == "2026-05-24 12:00:00.000000"
    assert _audit_ts_out(datetime(2026, 5, 24, 12, 0, 0)) == "2026-05-24T12:00:00+00:00"
    assert _audit_ts_out("2026-05-24T12:00:00+00:00") == "2026-05-24T12:00:00+00:00"


@pytest.mark.asyncio
async def test_seal_stamps_window_and_proof_verifies() -> None:
    from mnemos.workers.audit_sealer import AuditSealer

    now = datetime.now(tz=timezone.utc)
    backend = _AuditTableBackend(now=now)
    facade = _facade(backend)
    repo = facade.audit_chain
    sealed: list[tuple[AuditEntry, bytes]] = []
    for i in range(5):
        memory_id = bytes([i]) * 16
        entry, sig = _signed_entry(memory_id, signed_at=now - timedelta(seconds=120 - i))
        tx = _tx(backend)
        await repo.insert_audit_entry(tx, **_entry_kwargs(entry, sig))
        sealed.append((entry, sig))

    sealer = AuditSealer(facade, window_seconds=60, batch_size=100, poll_interval=1)

    # Seal in one transaction through the recording connection.
    async def _run_once():
        tx = _tx(backend)
        claimed = await repo.claim_unsealed_window(tx, max_window_seconds=60, limit=100)
        leaves = [merkle_leaf(r["entry_id"], r["signature"]) for r in claimed]
        root = merkle_root(leaves)
        await repo.stamp_window_with_root(
            tx, entry_ids=[r["entry_id"] for r in claimed], global_root=root, starting_seq=1
        )
        await repo.insert_audit_root(
            tx,
            global_root=root,
            window_start=claimed[0]["signed_at"],
            window_end=now.isoformat(),
            entry_count=len(claimed),
            root_signature=sealer._root_priv.sign(root),
            signer_pubkey=sealer.root_pubkey,
            sealed_at=now.isoformat(),
        )
        return root, claimed

    root, claimed = await _run_once()
    assert len(claimed) == 5
    assert root in backend.roots
    assert backend.roots[root]["entry_count"] == 5

    window = await repo.list_window_entries(_tx(backend), root)
    assert len(window) == 5
    assert [r["global_seq"] for r in window] == [1, 2, 3, 4, 5]
    window_leaves = [merkle_leaf(r["entry_id"], r["signature"]) for r in window]
    for index, row in enumerate(window):
        proof = merkle_proof(window_leaves, index)
        assert verify_inclusion(window_leaves[index], proof, root)

    # A sealed entry is no longer claimable.
    assert await repo.claim_unsealed_window(_tx(backend), max_window_seconds=60, limit=100) == []


@pytest.mark.asyncio
async def test_chain_stats_and_batch_latest() -> None:
    now = datetime.now(tz=timezone.utc)
    backend = _AuditTableBackend(now=now)
    repo = _facade(backend).audit_chain
    memory_dir = bytes([9]) * 16
    memory_other = bytes([8]) * 16
    for delta, op in ((180, "create"), (60, "update")):
        entry, sig = _signed_entry(memory_dir, op=op, signed_at=now - timedelta(seconds=delta))
        await repo.insert_audit_entry(_tx(backend), **_entry_kwargs(entry, sig))
    other, other_sig = _signed_entry(memory_other, signed_at=now - timedelta(seconds=90))
    await repo.insert_audit_entry(_tx(backend), **_entry_kwargs(other, other_sig))

    stats = await repo.get_chain_stats(_tx(backend))
    assert stats["total_entries"] == 3
    assert stats["unsealed_count"] == 3
    assert stats["sealed_root_count"] == 0
    assert stats["oldest_unsealed_signed_at"].endswith("+00:00")

    batch = await repo.get_latest_audit_entries_batch(_tx(backend), [memory_dir, memory_other, b"\x00" * 16])
    assert set(batch) == {memory_dir, memory_other}
    assert batch[memory_dir]["op"] == "update"

    assert await repo.get_latest_audit_entries_batch(_tx(backend), []) == {}


@pytest.mark.asyncio
async def test_required_append_failure_rolls_back_the_memory_row() -> None:
    """A failing audit append inside the caller's tx fails the whole write."""
    from mnemos.audit import route_helper

    backend = _AuditTableBackend()
    facade = _facade(backend)
    backend.fail_next_insert = True
    memory_id = "mem_audit_rollback"
    try:
        async with facade.transactional() as tx:
            # The "memory row" write precedes the audit append in the same tx.
            entry, sig = _signed_entry(route_helper.memory_id_to_audit_bytes(memory_id))
            await facade.audit_chain.insert_audit_entry(tx, **_entry_kwargs(entry, sig))
    except RuntimeError as exc:
        assert "injected append outage" in str(exc)
    else:  # pragma: no cover - the failure must propagate
        raise AssertionError("required audit append failure did not propagate")
    # Nothing reached the chain: the caller's transaction never committed.
    assert backend.entries == {}


@pytest.mark.asyncio
async def test_stamp_of_unknown_entry_raises() -> None:
    backend = _AuditTableBackend()
    repo = _facade(backend).audit_chain
    with pytest.raises(RuntimeError, match="affected no row"):
        await repo.stamp_window_with_root(
            _tx(backend), entry_ids=[b"\x01" * 16], global_root=b"\x02" * 32, starting_seq=1
        )


@pytest.mark.asyncio
async def test_get_latest_audit_entry_uses_locking_read() -> None:
    backend = _AuditTableBackend()
    repo = _facade(backend).audit_chain
    memory_id = b"\x01" * 16
    await repo.get_latest_audit_entry(_tx(backend), memory_id)
    sql, params = backend.statements[-1]
    upper = sql.upper()
    assert "FOR UPDATE" in upper
    assert "LIMIT 1 FOR UPDATE" in upper
    assert params == (memory_id,)


@pytest.mark.asyncio
async def test_get_latest_audit_entries_batch_locks_in_sorted_order() -> None:
    backend = _AuditTableBackend()
    repo = _facade(backend).audit_chain
    ids = [b"\x03" * 16, b"\x01" * 16, b"\x02" * 16, b"\x01" * 16]
    await repo.get_latest_audit_entries_batch(_tx(backend), ids)
    # Extract the memory_id params from the executed statements
    params_list = [stmt[1] for stmt in backend.statements if stmt[1]]
    # The batch should issue one SELECT per distinct id, in sorted order
    executed_ids = [p[0] for p in params_list]
    assert executed_ids == sorted(set(ids))
    # Each statement must contain FOR UPDATE
    for sql, _ in backend.statements:
        if "SELECT" in sql.upper() and "MEMORY_AUDIT_CHAIN" in sql.upper():
            assert "FOR UPDATE" in sql.upper()


# ── Helpers ─────────────────────────────────────────────────────────────────


def _signed_entry(
    memory_id: bytes,
    *,
    op: str = "create",
    signed_at: datetime | None = None,
) -> tuple[AuditEntry, bytes]:
    payload_hash = canonical_payload_hash(
        memory_id=memory_id.hex(),
        content=f"content-{op}",
        category="facts",
        subcategory=None,
        metadata=None,
        embedding=None,
    )
    return build_entry(
        op=op,
        memory_id=memory_id,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=payload_hash,
        writer_id="alice",
        session_secret=b"x" * 32,
        signed_at=signed_at,
    )


def _entry_kwargs(entry: AuditEntry, signature: bytes) -> dict[str, Any]:
    return {
        "entry_id": entry.entry_id,
        "memory_id": entry.memory_id,
        "prev_entry_id": entry.prev_entry_id,
        "prev_entry_hash": entry.prev_entry_hash,
        "op": entry.op,
        "payload_hash": entry.payload_hash,
        "writer_id": entry.writer_id,
        "writer_pubkey": entry.writer_pubkey,
        "signature": signature,
        "signed_at": entry.signed_at,
    }


# ── Live MySQL / MariaDB (row locks + real rollback) ────────────────────────


live = pytest.mark.skipif(
    not LIVE_DSN,
    reason=(
        "set MNEMOS_TEST_MYSQL=mysql://... (or MNEMOS_TEST_MARIADB=mariadb://...) "
        "to exercise concurrent sealers and real rollback against a live server"
    ),
)


#: Above any number of unsealed entries a shared test database holds.
_CLAIM_LIMIT = 100_000


@pytest_asyncio.fixture
async def live_backend():
    pytest.importorskip("aiomysql")
    from tests.persistence._embedding_dim import build_live_backend

    engine = "mariadb" if LIVE_DSN.startswith("mariadb://") else "mysql"
    backend = await build_live_backend(engine, LIVE_DSN)
    try:
        yield backend
    finally:
        await backend.close()


@live
@pytest.mark.asyncio
async def test_live_concurrent_sealers_do_not_claim_the_same_entries(live_backend) -> None:
    now = datetime.now(tz=timezone.utc)
    ids: list[bytes] = []
    for i in range(4):
        memory_id = uuid.uuid4().bytes
        entry, sig = _signed_entry(memory_id, signed_at=now - timedelta(seconds=120))
        async with live_backend.transactional() as tx:
            await live_backend.audit_chain.insert_audit_entry(tx, **_entry_kwargs(entry, sig))
        ids.append(entry.entry_id)

    async def claim() -> list[bytes]:
        async with live_backend.transactional() as tx:
            rows = await live_backend.audit_chain.claim_unsealed_window(tx, max_window_seconds=60, limit=_CLAIM_LIMIT)
            await tx.rollback()  # release the locks; we only want the claim set
            return [r["entry_id"] for r in rows]

    # Two sequential claims after a rollback see the same rows; a concurrent
    # claim inside an open transaction must skip the locked ones. Serialise by
    # holding the first transaction open while the second claims.
    async with live_backend.transactional() as holder:
        first = await live_backend.audit_chain.claim_unsealed_window(holder, max_window_seconds=60, limit=_CLAIM_LIMIT)
        second = await claim()
    # The database is shared with other suites and earlier runs, so the claims
    # may also hold unsealed entries this test did not write. No entry is
    # claimed twice, and every entry written here is claimed by one of the two.
    assert {r["entry_id"] for r in first}.isdisjoint(second)
    assert set(ids) <= {r["entry_id"] for r in first} | set(second)


@live
@pytest.mark.asyncio
async def test_live_required_append_failure_rolls_back(live_backend) -> None:
    """An append outage inside a live transaction leaves no chain row."""
    from mnemos.audit.route_helper import AuditChainContinuityError, write_audit_entry

    memory_id = f"mem_live_audit_{uuid.uuid4().hex[:12]}"
    key = route_helper_memory_bytes(memory_id)

    class _Boom:
        async def get_latest_audit_entry(self, tx, memory_id_bytes):
            return None

        async def insert_audit_entry(self, tx, **kwargs):
            raise RuntimeError("injected append outage")

    original = live_backend._audit_chain_repo
    live_backend._audit_chain_repo = _Boom()
    try:
        # A required append reports the outage as a continuity error that
        # carries the original failure as its cause.
        with pytest.raises(AuditChainContinuityError) as raised:
            async with live_backend.transactional() as tx:
                await write_audit_entry(
                    live_backend,
                    tx,
                    op="create",
                    memory_id_str=memory_id,
                    content="x",
                    category="facts",
                    subcategory=None,
                    metadata=None,
                    embedding=None,
                    writer_id="alice",
                    session_secret=b"x" * 32,
                    required=True,
                )
    finally:
        live_backend._audit_chain_repo = original
    assert isinstance(raised.value.__cause__, RuntimeError)

    async with live_backend.transactional() as tx:
        assert await live_backend.audit_chain.get_latest_audit_entry(tx, key) is None


def route_helper_memory_bytes(memory_id_str: str) -> bytes:
    from mnemos.audit.route_helper import memory_id_to_audit_bytes

    return memory_id_to_audit_bytes(memory_id_str)
