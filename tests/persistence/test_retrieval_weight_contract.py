"""Shared contract suite for :class:`RetrievalWeightRepository` (V8-O07, J3).

Parametrised over every backend that owns a weight-ledger repository:

* ``memory`` — always runs (the in-memory reference in
  ``mnemos.persistence.retrieval_weight_memory``; the CI reference
  implementation, no server needed);
* ``sqlite`` — always runs, against a real SQLite file with the product
  migration applied;
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set (in a
  private schema it creates and drops), otherwise skips with a reason naming
  the variable;
* ``mysql`` / ``mariadb`` / ``oracle`` — same DSN-gated pattern
  (``MNEMOS_TEST_MYSQL_DSN``, ``MNEMOS_TEST_MARIADB_DSN``,
  ``MNEMOS_TEST_ORACLE_DSN``);
* ``db2`` — opts out of the weight ledger and skips as an unsupported
  backend with the named reason.

The cases are the contract, not the implementation:

1. ``type(cls).__abstractmethods__`` is empty for every conforming
   backend, and ``RETRIEVAL_WEIGHT_OPERATIONS`` names exactly those
   abstract methods so the advertised operation set cannot drift;
2. append transition and current head agree;
3. a ``signal_id`` replay is a duplicate and writes nothing;
4. a stale ``from_weight`` (a concurrent writer won first) conflicts;
5. the head is ordered ``signed_at DESC, transition_id DESC``;
6. the transition window is bounded, ordered and half-open;
7. ``verify_head`` reports a materialization mismatch separately;
8. ``limit`` values outside 1..ceiling are refused everywhere.
"""

from __future__ import annotations

import hashlib
import os
from decimal import Decimal
from types import SimpleNamespace
from contextvars import ContextVar
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import (
    RETRIEVAL_WEIGHT_LIST_MAX_LIMIT,
    RETRIEVAL_WEIGHT_OPERATIONS,
    RETRIEVAL_WEIGHT_UNSUPPORTED_BACKENDS,
    MemoryWeightRow,
    RetrievalWeightConflict,
    RetrievalWeightDuplicate,
    RetrievalWeightInvalid,
    RetrievalWeightNotFound,
    RetrievalWeightRepository,
    RetrievalWeightTransitionRecord,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

CONFORMING_BACKENDS = ("memory",)
UNSUPPORTED_BACKENDS = RETRIEVAL_WEIGHT_UNSUPPORTED_BACKENDS
_DSN_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")
_CONTRACT_MEMORY_ID: ContextVar[str] = ContextVar("retrieval_weight_contract_memory_id", default="mem_contract")


def _audit_key() -> bytes:
    """Per-memory audit key; Oracle derives and verifies it from the memory id."""
    return hashlib.sha256(_CONTRACT_MEMORY_ID.get().encode()).digest()[:16]


def _tid(n: int) -> bytes:
    """Per-memory transition id, ordered by ``n``: ids are globally unique, so shared schemas must not reuse them."""
    return bytes([n]) + hashlib.sha256(f"{_CONTRACT_MEMORY_ID.get()}:{n}".encode()).digest()[:15]


@dataclass
class WeightHandle:
    """A backend instance + the transaction factory the contract uses."""

    backend: Any
    repo: RetrievalWeightRepository
    transaction: Callable[[], Any]


def _record(**overrides: Any) -> RetrievalWeightTransitionRecord:
    base: dict[str, Any] = {
        "transition_id": _tid(1),
        "memory_id": _CONTRACT_MEMORY_ID.get(),
        "audit_memory_key": _audit_key(),
        "owner_id": "owner",
        "namespace": "ns",
        "direction": "increase",
        "signal_source": "operator",
        "signal_id": "sig-1",
        "subject_id": "subject",
        "observed_at": "2026-01-01T00:00:00+00:00",
        "effective_at": "2026-01-01T00:00:01+00:00",
        "from_weight": "1.0000",
        "to_weight": "1.0500",
        "delta": "0.0500",
        "policy_version": 1,
        "reason_code": "accepted",
        "reverses_transition_id": None,
        "target_weight": None,
        "evidence_hash": b"\x03" * 32,
        "payload_hash": b"\x04" * 32,
        "writer_id": "writer",
        "writer_pubkey": b"\x05" * 32,
        "signed_at": "2026-01-01T00:00:02+00:00",
    }
    base.update(overrides)
    return RetrievalWeightTransitionRecord(**base)


async def _memory_handle() -> AsyncIterator[WeightHandle]:
    from mnemos.persistence.retrieval_weight_memory import InMemoryRetrievalWeightRepository, _NullTransaction

    repo = InMemoryRetrievalWeightRepository()
    memory_id = f"mem_{uuid4().hex}"
    token = _CONTRACT_MEMORY_ID.set(memory_id)
    repo.register_memory(MemoryWeightRow(memory_id=memory_id, owner_id="owner", namespace="ns", weight=None))

    def _tx() -> Any:
        return _NullTransaction()

    try:
        yield WeightHandle(backend=None, repo=repo, transaction=_tx)
    finally:
        _CONTRACT_MEMORY_ID.reset(token)


async def _mysql_handle(engine: str, default_weight: str = "1.0000") -> AsyncIterator[WeightHandle]:
    from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

    env_name = {"mysql": MYSQL_DSN_ENV, "mariadb": MARIADB_DSN_ENV}[engine]
    if env_name not in os.environ:
        pytest.skip(f"live {engine} arm needs {env_name}")
    memory_id = f"rw_{uuid4().hex}"
    token = _CONTRACT_MEMORY_ID.set(memory_id)
    try:
        if engine == "mysql":
            from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

            pool = await create_mysql_pool(os.environ[env_name], min_size=1, max_size=2)
            try:
                backend = MysqlBackend(pool, provisioned_settings(await read_provisioned_width(engine, pool)))
                await backend.open()
            except BaseException:
                pool.close()
                await pool.wait_closed()
                raise
        else:
            from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

            pool = await create_mariadb_pool(os.environ[env_name], min_size=1, max_size=2)
            try:
                backend = MariadbBackend(pool, provisioned_settings(await read_provisioned_width(engine, pool)))
                await backend.open()
            except BaseException:
                pool.close()
                await pool.wait_closed()
                raise
        try:
            async with backend.transactional() as tx:
                async with tx.conn.cursor() as cursor:
                    await cursor.execute(
                        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) "
                        "VALUES (%s, 'contract', %s, 'contract', 'owner', 'ns')",
                        (memory_id, uuid4().hex),
                    )
            yield WeightHandle(backend=backend, repo=backend.retrieval_weights, transaction=backend.transactional)
        finally:
            try:
                async with backend.transactional() as tx:
                    async with tx.conn.cursor() as cursor:
                        await cursor.execute(
                            "DELETE FROM memory_retrieval_weight_transitions WHERE memory_id = %s",
                            (memory_id,),
                        )
                        await cursor.execute("DELETE FROM memories WHERE id = %s", (memory_id,))
            finally:
                await backend.close()
    finally:
        _CONTRACT_MEMORY_ID.reset(token)


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[WeightHandle]:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    memory_id = f"rw_{uuid4().hex}"
    token = _CONTRACT_MEMORY_ID.set(memory_id)
    backend = SqliteBackend(tmp_path / "retrieval-weight-contract.db", provisioned_settings())
    try:
        await backend.open()
        async with backend.transactional() as tx:
            await tx.conn.execute(
                "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) "
                "VALUES (?, 'contract', ?, 'contract', 'owner', 'ns')",
                (memory_id, uuid4().hex),
            )
        yield WeightHandle(backend=backend, repo=backend.retrieval_weights, transaction=backend.transactional)
    finally:
        try:
            await backend.close()
        finally:
            _CONTRACT_MEMORY_ID.reset(token)


async def _postgres_handle() -> AsyncIterator[WeightHandle]:
    """Live PostgreSQL arm in a private schema.

    A shared test database may hold a ledger table left by an older migration
    shape, and ``CREATE TABLE IF NOT EXISTS`` would silently keep it. The arm
    therefore provisions the product schema in a schema of its own and drops it.
    """
    if POSTGRES_DSN_ENV not in os.environ:
        pytest.skip(f"live postgres arm needs {POSTGRES_DSN_ENV}")
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend
    from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

    dsn = os.environ[POSTGRES_DSN_ENV]
    schema = f"rw_{uuid4().hex[:16]}"
    memory_id = f"rw_{uuid4().hex}"
    token = _CONTRACT_MEMORY_ID.set(memory_id)
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
        pool = await asyncpg.create_pool(
            dsn, min_size=1, max_size=2, server_settings={"search_path": f'"{schema}",public'}
        )
    except BaseException:
        await admin.close()
        _CONTRACT_MEMORY_ID.reset(token)
        raise
    backend = None
    try:
        backend = PostgresBackend(pool, provisioned_settings(await read_provisioned_width("postgres", pool)))
        await backend.open()
        async with backend.transactional() as tx:
            await tx.conn.execute(
                "INSERT INTO memories (id, content, category, owner_id, namespace) "
                "VALUES ($1, 'contract', 'contract', 'owner', 'ns')",
                memory_id,
            )
        yield WeightHandle(backend=backend, repo=backend.retrieval_weights, transaction=backend.transactional)
    finally:
        try:
            if backend is not None:
                await backend.close()
            else:
                await pool.close()
        finally:
            try:
                await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            finally:
                await admin.close()
                _CONTRACT_MEMORY_ID.reset(token)


async def _oracle_handle() -> AsyncIterator[WeightHandle]:
    if ORACLE_DSN_ENV not in os.environ:
        pytest.skip(f"live oracle arm needs {ORACLE_DSN_ENV}")
    from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
    from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

    memory_id = f"rw_{uuid4().hex}"
    token = _CONTRACT_MEMORY_ID.set(memory_id)
    pool = await create_oracle_pool(os.environ[ORACLE_DSN_ENV], min_size=1, max_size=2)
    try:
        backend = OracleBackend(pool, provisioned_settings(await read_provisioned_width("oracle", pool)))
        await backend.open()
    except BaseException:
        await pool.close()
        _CONTRACT_MEMORY_ID.reset(token)
        raise
    try:
        async with backend.transactional() as tx:
            cursor = tx.conn.cursor()
            try:
                await cursor.execute(
                    "INSERT INTO memories (id, content, owner_id, namespace) VALUES (:id, :content, :owner, :ns)",
                    {"id": memory_id, "content": "contract", "owner": "owner", "ns": "ns"},
                )
            finally:
                cursor.close()
        yield WeightHandle(backend=backend, repo=backend.retrieval_weights, transaction=backend.transactional)
    finally:
        try:
            async with backend.transactional() as tx:
                cursor = tx.conn.cursor()
                try:
                    await cursor.execute(
                        "DELETE FROM memory_retrieval_weight_transitions WHERE memory_id=:id", {"id": memory_id}
                    )
                    await cursor.execute("DELETE FROM memories WHERE id=:id", {"id": memory_id})
                finally:
                    cursor.close()
        finally:
            await backend.close()
            _CONTRACT_MEMORY_ID.reset(token)


@pytest_asyncio.fixture(params=["memory", "sqlite", "postgres", "mysql", "mariadb", "oracle"])
async def conforming(request: Any, tmp_path: Any) -> AsyncIterator[WeightHandle]:
    if request.param == "memory":
        async for handle in _memory_handle():
            yield handle
    elif request.param == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
    elif request.param == "postgres":
        async for handle in _postgres_handle():
            yield handle
    elif request.param in {"mysql", "mariadb"}:
        async for handle in _mysql_handle(request.param):
            yield handle
    elif request.param == "oracle":
        async for handle in _oracle_handle():
            yield handle
    else:  # pragma: no cover — every conforming engine has an arm above
        raise AssertionError(f"unknown conforming backend {request.param!r}")


def _unsupported_params() -> list[Any]:
    return list(UNSUPPORTED_BACKENDS)


@pytest_asyncio.fixture(params=_unsupported_params())
async def unsupported(request: Any) -> AsyncIterator[WeightHandle]:
    name = request.param
    if name in {"sqlite", "postgres"}:
        pytest.fail(f"{name} was incorrectly classified as unsupported after J4")
    elif name == "mysql":
        if MYSQL_DSN_ENV not in os.environ:
            pytest.skip(f"live MySQL arm needs {MYSQL_DSN_ENV}")
        pytest.fail("MySQL was incorrectly classified as unsupported after J5")
    elif name == "mariadb":
        if MARIADB_DSN_ENV not in os.environ:
            pytest.skip(f"live MariaDB arm needs {MARIADB_DSN_ENV}")
        pytest.fail("MariaDB was incorrectly classified as unsupported after J5")
    elif name == "oracle":
        pytest.fail("Oracle was incorrectly classified as unsupported after J6")
    elif name == "db2":
        if DB2_DSN_ENV not in os.environ:
            pytest.skip(f"live Db2 arm needs {DB2_DSN_ENV}")
        pytest.skip("unsupported backend: db2 — engine job J7 has not landed")
    else:  # pragma: no cover
        raise AssertionError(f"unknown backend {name!r}")
    raise AssertionError("unreachable")


def test_operation_set_matches_the_abc() -> None:
    assert set(RETRIEVAL_WEIGHT_OPERATIONS) == set(RetrievalWeightRepository.__abstractmethods__)


@pytest.mark.asyncio
async def test_append_and_head_agree(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        row = await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    assert row.to_weight == "1.0500"
    async with conforming.transaction() as tx:
        head = await conforming.repo.get_current_weight(tx, memory_id=_CONTRACT_MEMORY_ID.get())
    assert head is not None and head.weight == "1.0500"
    async with conforming.transaction() as tx:
        latest = await conforming.repo.latest_transition(tx, audit_memory_key=_audit_key())
    assert latest is not None and latest.transition_id == _tid(1)


@pytest.mark.asyncio
async def test_signal_replay_writes_nothing(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightDuplicate):
            await conforming.repo.append_transition(
                tx,
                record=_record(transition_id=_tid(9), to_weight="1.0600", delta="0.0100"),
                signature=b"\x07" * 64,
            )
    async with conforming.transaction() as tx:
        rows = await conforming.repo.list_transitions(tx, audit_memory_key=_audit_key())
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_stale_from_weight_conflicts(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightConflict):
            await conforming.repo.append_transition(
                tx,
                record=_record(transition_id=_tid(9), signal_id="sig-2", from_weight="1.0000"),
                signature=b"\x07" * 64,
            )


@pytest.mark.asyncio
async def test_head_ordering_with_equal_timestamps(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(
            tx,
            record=_record(
                transition_id=_tid(9),
                signal_id="sig-2",
                from_weight="1.0500",
                to_weight="1.0600",
                delta="0.0100",
                effective_at="2026-01-01T00:00:03+00:00",
            ),
            signature=b"\x07" * 64,
        )
    async with conforming.transaction() as tx:
        latest = await conforming.repo.latest_transition(tx, audit_memory_key=_audit_key())
    assert latest is not None and latest.transition_id == _tid(9)


@pytest.mark.asyncio
async def test_transition_that_does_not_sort_after_head_is_refused(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(transition_id=_tid(9)), signature=b"\x06" * 64)
    with pytest.raises(RetrievalWeightConflict):
        async with conforming.transaction() as tx:
            await conforming.repo.append_transition(
                tx,
                record=_record(
                    transition_id=_tid(1),
                    signal_id="sig-2",
                    from_weight="1.0500",
                    to_weight="1.0600",
                    delta="0.0100",
                ),
                signature=b"\x07" * 64,
            )
    async with conforming.transaction() as tx:
        latest = await conforming.repo.latest_transition(tx, audit_memory_key=_audit_key())
    assert latest is not None and latest.transition_id == _tid(9)


@pytest.mark.asyncio
async def test_oracle_refuses_a_foreign_audit_key(conforming: WeightHandle) -> None:
    if conforming.backend.__class__.__name__ != "OracleBackend":
        pytest.skip("only the Oracle ledger derives the key at verification")
    with pytest.raises(RetrievalWeightInvalid):
        async with conforming.transaction() as tx:
            await conforming.repo.append_transition(
                tx, record=_record(audit_memory_key=b"\x7f" * 16), signature=b"\x06" * 64
            )


@pytest.mark.asyncio
async def test_transition_window_is_bounded_and_half_open(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        rows = await conforming.repo.transition_window(
            tx,
            namespace="ns",
            since="2026-01-01T00:00:00+00:00",
            until="2026-01-02T00:00:00+00:00",
        )
    assert len(rows) == 1
    async with conforming.transaction() as tx:
        empty = await conforming.repo.transition_window(
            tx,
            namespace="ns",
            since="2026-01-02T00:00:00+00:00",
            until="2026-01-03T00:00:00+00:00",
        )
    assert empty == []
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightInvalid):
            await conforming.repo.transition_window(
                tx,
                namespace="ns",
                since="2026-01-02T00:00:00+00:00",
                until="2026-01-01T00:00:00+00:00",
            )


@pytest.mark.asyncio
async def test_transition_window_excludes_its_upper_bound(conforming: WeightHandle) -> None:
    """A row signed exactly at ``until`` is outside the half-open window; at ``since`` it is inside."""
    signed_at = "2026-01-01T00:00:02+00:00"
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(signed_at=signed_at), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        before = await conforming.repo.transition_window(
            tx, namespace="ns", since="2026-01-01T00:00:00+00:00", until=signed_at
        )
        at_start = await conforming.repo.transition_window(
            tx, namespace="ns", since=signed_at, until="2026-01-01T00:00:03+00:00"
        )
        listed_before = await conforming.repo.list_transitions(
            tx, audit_memory_key=_audit_key(), since="2026-01-01T00:00:00+00:00", until=signed_at
        )
    assert before == [] and listed_before == []
    assert [row.transition_id for row in at_start] == [_tid(1)]


@pytest.mark.asyncio
async def test_empty_or_inverted_windows_are_refused(conforming: WeightHandle) -> None:
    same = "2026-01-01T00:00:02+00:00"
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightInvalid):
            await conforming.repo.transition_window(tx, namespace="ns", since=same, until=same)
        with pytest.raises(RetrievalWeightInvalid):
            await conforming.repo.list_transitions(tx, audit_memory_key=_audit_key(), since=same, until=same)


@pytest.mark.asyncio
async def test_non_ascii_digit_instants_are_refused(conforming: WeightHandle) -> None:
    arabic = "\u0662\u0660\u0662\u0666-01-01T00:00:00+00:00"
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightInvalid):
            await conforming.repo.transition_window(tx, namespace="ns", since=arabic, until="2027-01-01T00:00:00+00:00")
    with pytest.raises(RetrievalWeightInvalid):
        _record(signed_at=arabic)


@pytest.mark.asyncio
async def test_not_found_does_not_echo_the_memory_id(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightNotFound) as caught:
            await conforming.repo.lock_memory_for_weight_update(tx, memory_id="mem_secret_marker")
        with pytest.raises(RetrievalWeightNotFound) as verify_caught:
            await conforming.repo.verify_head(tx, memory_id="mem_secret_marker")
    assert "mem_secret_marker" not in str(caught.value)
    assert "mem_secret_marker" not in str(verify_caught.value)


@pytest.mark.asyncio
async def test_limit_ceiling_is_enforced(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    window = {"since": "2026-01-01T00:00:00+00:00", "until": "2026-01-02T00:00:00+00:00"}
    async with conforming.transaction() as tx:
        at_ceiling = await conforming.repo.list_transitions(
            tx, audit_memory_key=_audit_key(), limit=RETRIEVAL_WEIGHT_LIST_MAX_LIMIT
        )
        assert len(at_ceiling) == 1
        for limit in (0, -1, RETRIEVAL_WEIGHT_LIST_MAX_LIMIT + 1, 10**9):
            with pytest.raises(RetrievalWeightInvalid):
                await conforming.repo.list_transitions(tx, audit_memory_key=_audit_key(), limit=limit)
            with pytest.raises(RetrievalWeightInvalid):
                await conforming.repo.transition_window(tx, namespace="ns", limit=limit, **window)


@pytest.mark.asyncio
async def test_verify_head_valid_and_mismatch(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        head = await conforming.repo.get_current_weight(tx, memory_id=_CONTRACT_MEMORY_ID.get())
        if head is not None:
            await conforming.repo.append_transition(
                tx,
                record=_record(from_weight=head.weight or "1.0000"),
                signature=b"\x06" * 64,
            )
        else:
            await conforming.repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    async with conforming.transaction() as tx:
        verdict = await conforming.repo.verify_head(tx, memory_id=_CONTRACT_MEMORY_ID.get())
    assert verdict.valid is True
    assert verdict.verified_weight == "1.0500"


@pytest.mark.asyncio
async def test_first_transition_checks_effective_default(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightConflict):
            await conforming.repo.append_transition(
                tx,
                record=_record(from_weight="0.9000"),
                signature=b"\x06" * 64,
            )
    async with conforming.transaction() as tx:
        head = await conforming.repo.get_current_weight(tx, memory_id=_CONTRACT_MEMORY_ID.get())
    assert head is not None and head.weight is None


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["memory", "mysql", "mariadb"])
async def test_configured_default_weight_is_used(engine: str) -> None:
    if engine in {"mysql", "mariadb"}:
        from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

        env_name = {"mysql": MYSQL_DSN_ENV, "mariadb": MARIADB_DSN_ENV}[engine]
        if env_name not in os.environ:
            pytest.skip(f"live {engine} arm needs {env_name}")
        memory_id = f"rw_default_{uuid4().hex}"
        default_weight = "2.5000"
        token = _CONTRACT_MEMORY_ID.set(memory_id)
        try:
            if engine == "mysql":
                from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

                pool = await create_mysql_pool(os.environ[env_name], min_size=1, max_size=2)
                settings = provisioned_settings(await read_provisioned_width(engine, pool))
                settings.retrieval_weight = SimpleNamespace(default_weight=default_weight)
                backend = MysqlBackend(pool, settings)
            else:
                from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

                pool = await create_mariadb_pool(os.environ[env_name], min_size=1, max_size=2)
                settings = provisioned_settings(await read_provisioned_width(engine, pool))
                settings.retrieval_weight = SimpleNamespace(default_weight=default_weight)
                backend = MariadbBackend(pool, settings)
            try:
                await backend.open()
            except BaseException:
                pool.close()
                await pool.wait_closed()
                raise
            try:
                repo = backend.retrieval_weights
                async with backend.transactional() as tx:
                    async with tx.conn.cursor() as cursor:
                        await cursor.execute(
                            "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) "
                            "VALUES (%s, 'contract', %s, 'contract', 'owner', 'ns')",
                            (memory_id, uuid4().hex),
                        )
                    with pytest.raises(RetrievalWeightConflict):
                        await repo.append_transition(
                            tx,
                            record=_record(from_weight="1.0000"),
                            signature=b"\x06" * 64,
                        )
                    await repo.append_transition(
                        tx,
                        record=_record(from_weight=default_weight),
                        signature=b"\x06" * 64,
                    )
            finally:
                try:
                    async with backend.transactional() as tx:
                        async with tx.conn.cursor() as cursor:
                            await cursor.execute(
                                "DELETE FROM memory_retrieval_weight_transitions WHERE memory_id = %s",
                                (memory_id,),
                            )
                            await cursor.execute("DELETE FROM memories WHERE id = %s", (memory_id,))
                finally:
                    await backend.close()
        finally:
            _CONTRACT_MEMORY_ID.reset(token)
    else:
        from mnemos.persistence.retrieval_weight_memory import (
            InMemoryRetrievalWeightRepository,
            _NullTransaction,
        )

        repo = InMemoryRetrievalWeightRepository(default_weight="2.5000")
        repo.register_memory(
            MemoryWeightRow(memory_id="configured-default", owner_id="owner", namespace="ns", weight=None)
        )
        async with _NullTransaction() as tx:
            with pytest.raises(RetrievalWeightConflict):
                await repo.append_transition(
                    tx,
                    record=_record(memory_id="configured-default", from_weight="1.0000"),
                    signature=b"\x06" * 64,
                )
            await repo.append_transition(
                tx,
                record=_record(memory_id="configured-default", from_weight="2.5000"),
                signature=b"\x06" * 64,
            )


@pytest.mark.asyncio
async def test_unledgered_memory_with_materialized_weight_is_mismatch(conforming: WeightHandle) -> None:
    memory_id = _CONTRACT_MEMORY_ID.get()
    async with conforming.transaction() as tx:
        if hasattr(conforming.repo, "register_memory"):
            conforming.repo.register_memory(
                MemoryWeightRow(memory_id=memory_id, owner_id="owner", namespace="ns", weight="1.2500")
            )
        else:
            if conforming.backend.__class__.__name__ == "OracleBackend":
                cursor = tx.conn.cursor()
                try:
                    await cursor.execute(
                        "UPDATE memories SET retrieval_weight = :w WHERE id = :id",
                        {"w": Decimal("1.2500"), "id": memory_id},
                    )
                finally:
                    cursor.close()
            elif conforming.backend.__class__.__name__ == "SqliteBackend":
                await tx.conn.execute("UPDATE memories SET retrieval_weight = ? WHERE id = ?", (1.25, memory_id))
            elif conforming.backend.__class__.__name__ == "PostgresBackend":
                await tx.conn.execute(
                    "UPDATE memories SET retrieval_weight = $1 WHERE id = $2", Decimal("1.2500"), memory_id
                )
            else:
                async with tx.conn.cursor() as cursor:
                    await cursor.execute(
                        "UPDATE memories SET retrieval_weight = %s WHERE id = %s",
                        ("1.2500", memory_id),
                    )
        verdict = await conforming.repo.verify_head(tx, memory_id=memory_id)
    assert verdict.valid is False
    assert verdict.reason_codes == ("materialization_mismatch",)
    assert verdict.current_weight == "1.2500"
    assert verdict.verified_weight is None


@pytest.mark.asyncio
async def test_lock_missing_memory_raises(conforming: WeightHandle) -> None:
    async with conforming.transaction() as tx:
        with pytest.raises(RetrievalWeightNotFound):
            await conforming.repo.lock_memory_for_weight_update(tx, memory_id="missing")


@pytest.mark.asyncio
async def test_unsupported_backend_arm_is_documented(unsupported: WeightHandle) -> None:
    raise AssertionError("unsupported fixture must skip, never yield")
