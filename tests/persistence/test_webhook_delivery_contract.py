"""Webhook delivery-lifecycle contract across every engine we ship.

E7: webhook CRUD existed on all engines while the delivery lifecycle
(claim, attempt, retry, dead-letter) was exercised end to end on
PostgreSQL only. The lifecycle repository methods now exist on every
engine (sqlite, postgres, mysql, mariadb, oracle, db2 — mariadb and db2
inherit verbatim from mysql and oracle), so this module pins the shared
semantics once and runs the same checks against each engine:

* ``sqlite`` always runs (tmp-file database, the CI reference
  implementation — ``SqliteWebhookRepository`` directly);
* ``postgres`` runs only when ``MNEMOS_TEST_DB`` names a live database,
  otherwise it skips with a reason that names the variable;
* ``mysql`` runs only when ``MNEMOS_TEST_MYSQL`` names a live MySQL
  instance, and ``mariadb`` only when ``MNEMOS_TEST_MARIADB`` names a
  live MariaDB instance — each arm reads its OWN variable and never the
  other's, so setting only one runs exactly one arm and setting both
  runs each arm against its own server (round-2 review finding #2: the
  arms used to share one fallback, which ran the mysql arm against
  MariaDB and the mariadb arm against MySQL). The arm provisions the
  webhook-only schema itself (via the shared helper in
  ``tests/webhook_schema_helpers.py``, which re-exports the idempotent
  ``_ensure_webhook_schema`` from ``tests/test_mysql_webhook_repository.py``)
  and deletes the rows it created on teardown, so it works against a
  fresh database and does not accumulate rows across tests or reruns;
* ``oracle`` runs only when ``MNEMOS_TEST_ORACLE`` names a live instance,
  provisioning the webhook-only schema from
  ``tests/test_oracle_webhook_repository.py`` and cleaning up its rows on
  teardown;
* ``db2`` runs only when ``MNEMOS_TEST_DB2`` names a live instance,
  provisioning the webhook-only schema from
  ``tests/test_db2_webhook_repository.py`` through the idempotent
  wrapper in ``tests/webhook_schema_helpers.py`` (plain ``CREATE TABLE``
  DDL, re-run-safe via the SQLCODE -601 / SQLSTATE 42710 guard) and
  cleaning up its rows on teardown.

The live arms (postgres, mysql, mariadb, oracle, db2) each track the
``owner_id`` values they create and delete every delivery/subscription they
seeded when the handle closes, so the shared target database is left clean
even though ``claim_due_deliveries`` and ``repair_delivery_chains`` operate
across the whole database with no owner/namespace filter.

The cases are the contract, not the implementation:

1. claim is idempotent — a second worker cannot steal an unexpired lease;
2. claims are bounded — ``max_attempts`` and the writer-revision fence
   gate every claim;
3. a retryable failure schedules exactly one successor with a positive
   backoff delay, and exhaustion ends abandoned with no successor;
4. a success is terminal and converges racing duplicates;
5. ``store_delivery_response_body`` never changes status or lease fields;
6. ``repair_delivery_chains`` terminalizes unleased live rows made
   obsolete by a chain peer and never steals an unexpired lease;
7. ``claim_due_deliveries`` with ``limit <= 0`` returns ``[]`` without
   touching the database on every engine;
8. every engine rejects non-positive policy inputs (``lease_seconds``,
   ``max_attempts``, short ``backoff_schedule``) the same way.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.core.webhook_constants import NEW_CODE_WRITER_REVISION
from mnemos.persistence.base import (
    WebhookDeliveryOutcome,
    WebhookRepository,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_DB"
MYSQL_DSN_ENVS = ("MNEMOS_TEST_MYSQL", "MNEMOS_TEST_MARIADB")
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE"
DB2_DSN_ENV = "MNEMOS_TEST_DB2"

_LIVE_ENVS = (POSTGRES_DSN_ENV, *MYSQL_DSN_ENVS, ORACLE_DSN_ENV, DB2_DSN_ENV)

# Teardown cleanup runs in a ``finally`` after the test body has already
# decided pass/fail, so a cleanup error must never mask the test result —
# but silently swallowing it (a bare ``except Exception: pass``) hides real
# leaks. Log at WARNING so an operator sees that rows may have been left
# behind without failing the (already-decided) test.
_logger = logging.getLogger(__name__)


def _owner() -> str:
    return f"webhook_contract_{uuid.uuid4().hex[:12]}"


def _tok(name: str) -> str:
    """Deterministic UUID lease token: PostgreSQL types lease_token as uuid."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"webhook-contract/{name}"))


def _event() -> str:
    return f"contract.{uuid.uuid4().hex[:12]}"


async def _seed_subscription(
    repo: WebhookRepository,
    tx: Any,
    *,
    owner_id: str,
    namespace: str = "default",
    event_type: str,
    handle: "EngineHandle | None" = None,
) -> str:
    subscription_id = str(uuid.uuid4())
    if handle is not None and handle.backend_name == "postgres":
        # PostgreSQL enforces webhook_subscriptions.owner_id -> users(id).
        from mnemos.persistence.postgres import _postgres_tx

        await _postgres_tx(tx).conn.execute(
            "INSERT INTO users (id, username, role) VALUES ($1, $1, 'user') "
            "ON CONFLICT (id) DO NOTHING",
            owner_id,
        )
    await repo.create_subscription(
        tx,
        subscription_id=subscription_id,
        url="https://example.com/hook",
        events=(event_type,),
        secret="contract-secret",
        description="delivery contract",
        owner_id=owner_id,
        namespace=namespace,
    )
    # Track the owner so live-engine handles can delete these rows on
    # teardown (finding #2). The SQLite arm uses a fresh tmp-file database
    # per test and does not need cleanup, but tracking is harmless there.
    if handle is not None:
        handle._owners.add(owner_id)
    return subscription_id


async def _dispatch_one(
    repo: WebhookRepository,
    tx: Any,
    event_type: str,
    *,
    owner_id: str,
    namespace: str = "default",
) -> str:
    intents = await repo.dispatch_event(
        tx,
        event_type,
        {"probe": uuid.uuid4().hex},
        owner_id=owner_id,
        namespace=namespace,
    )
    assert len(intents) == 1
    return intents[0].delivery_id


# The retry successor is scheduled ``backoff_schedule[0]`` seconds after
# the previous attempt was finalized, on the engine's own clock. The
# contract tests use the minimum positive backoff (1s — finalize rejects
# non-positive delays) and wait this long before claiming the successor,
# so the wait covers the 1s schedule plus a margin for clock-granularity
# differences across the six engines (a second-truncated DB clock can lag
# real time by up to ~1s).
_SUCCESSOR_DUE_WAIT_S = 2.5


async def _insert_chain_peer_row(
    handle: EngineHandle,
    tx: Any,
    *,
    delivery_id: str,
    subscription_id: str,
    event_type: str,
    payload: str,
    payload_hash: str,
    attempt_num: int,
) -> None:
    """Fixture surgery: insert a synthetic LIVE row into an existing chain.

    ``repair_delivery_chains`` exists to terminalize live rows made
    obsolete by a chain peer (a newer attempt, or a succeeded peer), and
    the claim paths fence on ``max_attempts``. That obsolete-but-live
    state is unreachable through the repository API alone — the only API
    path that creates a chain peer (``finalize_delivery``) terminalizes
    the previous attempt in the same step — so the contract tests
    construct it directly.

    The INSERT mirrors each engine repository's own delivery INSERT shape
    (same columns, same bind style, explicit ``scheduled_at`` where the
    repository sets one explicitly) so it stays dialect-correct on all
    six engines. Column defaults (``superseded``, ``status_updated_at``,
    ``created``) cover everything not listed.
    """
    if handle.backend_name == "sqlite":
        from mnemos.persistence.sqlite import _execute

        conn = handle.repo._conn(tx)
        await _execute(
            conn,
            "INSERT INTO webhook_deliveries "
            "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
            "status, writer_revision) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)",
            (
                delivery_id,
                subscription_id,
                event_type,
                payload,
                payload_hash,
                attempt_num,
                NEW_CODE_WRITER_REVISION,
            ),
        )
    elif handle.backend_name == "postgres":
        from mnemos.persistence.postgres import _postgres_tx

        conn = _postgres_tx(tx).conn
        # Mirror the repository's own dispatch INSERT: ``$1::uuid`` with a
        # str delivery id, and a real UUID object for the uuid column.
        await conn.execute(
            "INSERT INTO webhook_deliveries "
            "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
            "status, writer_revision) VALUES ($1::uuid, $2, $3, $4, $5, $6, 'pending', $7)",
            delivery_id,
            uuid.UUID(subscription_id),
            event_type,
            payload,
            payload_hash,
            attempt_num,
            NEW_CODE_WRITER_REVISION,
        )
    elif handle.backend_name in ("mysql", "mariadb"):
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO webhook_deliveries "
                "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
                "status, scheduled_at, writer_revision) "
                "VALUES (%s, %s, %s, %s, %s, %s, 'pending', NOW(6), %s)",
                (
                    delivery_id,
                    subscription_id,
                    event_type,
                    payload,
                    payload_hash,
                    attempt_num,
                    NEW_CODE_WRITER_REVISION,
                ),
            )
    elif handle.backend_name in ("oracle", "db2"):
        from mnemos.persistence.oracle_helpers import _call, _conn_from_tx

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)

        # Oracle-shape SQL on purpose for BOTH arms. The Db2 arm reaches a
        # ``_Db2AsyncCursor`` (``_db2_handle`` opens the COMPAT pool via
        # ``create_db2_pool``), whose ``execute`` runs every statement
        # through ``_adapt_oracle_to_db2`` before ``ibm_db_dbi`` sees it —
        # so ``SYSTIMESTAMP`` / ``TIMESTAMP WITH TIME ZONE`` / ``:name``
        # binds with a dict are rewritten to ``CURRENT TIMESTAMP`` /
        # ``TIMESTAMP`` / ``?`` binds with a positional tuple at call time.
        # That is the same translation the shipped Db2 repositories rely
        # on (``Db2WebhookRepository`` inherits Oracle's ``dispatch_event``
        # verbatim and is protected by this cursor layer), so sharing one
        # INSERT here mirrors production instead of forking a Db2-native
        # copy of it.
        #
        # It DOES depend on that compat pool: ``_Db2NativeAsyncCursor``
        # (built by ``create_db2_native_pool``) does no translation and
        # rejects Oracle SQL with a RuntimeError. Check the cursor this
        # branch is about to use, so pointing ``_db2_handle`` at the
        # native pool fails here with a stated reason rather than
        # surfacing later as a confusing Db2 syntax error inside a
        # repair test.
        if handle.backend_name == "db2":
            from mnemos.persistence.db2 import _Db2AsyncCursor

            assert isinstance(cursor, _Db2AsyncCursor), (
                "the Db2 contract arm must use the compat pool "
                "(create_db2_pool): its cursor translates the Oracle-shape "
                "INSERT below into Db2 SQL. A native pool would reject it."
            )

        try:
            await _call(
                cursor.execute,
                "INSERT INTO webhook_deliveries ("
                "    id, subscription_id, event_type, payload, payload_hash,"
                "    attempt_num, status, scheduled_at, writer_revision"
                ") VALUES ("
                "    :id, :sub_id, :event_type, :payload, :payload_hash,"
                "    :attempt_num, 'pending', "
                "    CAST(SYSTIMESTAMP AS TIMESTAMP WITH TIME ZONE), :writer_rev"
                ")",
                {
                    "id": delivery_id,
                    "sub_id": subscription_id,
                    "event_type": event_type,
                    "payload": payload,
                    "payload_hash": payload_hash,
                    "attempt_num": attempt_num,
                    "writer_rev": NEW_CODE_WRITER_REVISION,
                },
            )
        finally:
            await _call(cursor.close)
    else:  # pragma: no cover — the engine fixture rejects unknown names first
        raise AssertionError(f"unknown webhook delivery contract engine: {handle.backend_name!r}")


# ── engine handles ────────────────────────────────────────────────────


@dataclass
class EngineHandle:
    backend_name: str
    repo: WebhookRepository
    open_tx: Callable[[], Any]
    # owner_ids created during this handle's lifetime; the live-engine
    # handles delete their rows on teardown so the suite does not leave
    # accumulating deliveries in the target database (finding #2). The
    # SQLite arm uses a fresh tmp-file database per test and needs none.
    _owners: set[str] = field(default_factory=set)


@asynccontextmanager
async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[EngineHandle]:
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "webhook-delivery-contract.db", SimpleNamespace())
    await backend.open()
    try:
        yield EngineHandle(
            backend_name="sqlite",
            repo=backend.webhooks,
            open_tx=backend.transactional,
        )
    finally:
        await backend.close()


@asynccontextmanager
async def _postgres_handle() -> AsyncIterator[EngineHandle]:
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend
    from tests.persistence._embedding_dim import live_settings

    pool = await asyncpg.create_pool(os.environ[POSTGRES_DSN_ENV], min_size=1, max_size=2)
    # Everything after the pool exists — backend open, handle build — runs
    # inside the ``try`` so a setup failure still closes the pool (round-2
    # review finding #5). ``backend``/``handle`` stay None until built.
    backend: Any = None
    handle: EngineHandle | None = None
    try:
        backend = PostgresBackend(pool, await live_settings("postgres", pool))
        await backend.open()
        handle = EngineHandle(
            backend_name="postgres",
            repo=backend.webhooks,
            open_tx=backend.transactional,
        )
        yield handle
    finally:
        # Delete every delivery/subscription this handle created so the
        # shared live database does not accumulate rows across tests or
        # reruns (finding #2). Keyed on the per-test owner_id.
        try:
            if handle is not None and handle._owners:
                async with pool.acquire() as conn:
                    # Explicit transaction: sibling handles commit their
                    # cleanup, and this makes the DELETEs durable even if
                    # the pool is ever created with autocommit disabled.
                    async with conn.transaction():
                        for owner_id in handle._owners:
                            await conn.execute(
                                "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                                "(SELECT id FROM webhook_subscriptions WHERE owner_id = $1)",
                                owner_id,
                            )
                            await conn.execute(
                                "DELETE FROM webhook_subscriptions WHERE owner_id = $1",
                                owner_id,
                            )
                            await conn.execute("DELETE FROM users WHERE id = $1", owner_id)
        except Exception as exc:  # noqa: BLE001 — teardown must not mask the test result
            _logger.warning(
                "webhook delivery contract teardown cleanup failed for %s "
                "(%d owner(s)); rows may remain in the live database: %s",
                handle.backend_name if handle is not None else "postgres",
                len(handle._owners) if handle is not None else 0,
                exc,
            )
        try:
            if backend is not None:
                await backend.close()
        finally:
            await pool.close()


@asynccontextmanager
async def _mysql_handle(dsn: str, backend_name: str) -> AsyncIterator[EngineHandle]:
    import aiomysql
    from urllib.parse import urlparse

    parsed = urlparse(dsn)
    from mnemos.persistence.mysql import MysqlWebhookRepository, _MysqlTransaction

    pool = await aiomysql.create_pool(
        host=parsed.hostname or "127.0.0.1",
        port=parsed.port or 3306,
        db=(parsed.path or "/mnemos_test").lstrip("/") or "mnemos_test",
        user=parsed.username or None,
        password=parsed.password or None,
        charset="utf8mb4",
        autocommit=False,
        minsize=1,
        maxsize=4,
    )
    # Schema provisioning and handle construction run inside the ``try``
    # so a setup failure (e.g. the schema helper raising) still closes the
    # pool (round-2 review finding #5).
    handle: EngineHandle | None = None
    try:
        # Provision webhook schema (idempotent)
        from tests.webhook_schema_helpers import ensure_mysql_webhook_schema

        async with pool.acquire() as conn:
            await ensure_mysql_webhook_schema(conn)
            await conn.commit()

        repo: WebhookRepository
        if backend_name == "mariadb":
            from mnemos.persistence.mariadb import MariadbWebhookRepository

            repo = MariadbWebhookRepository()
        else:
            repo = MysqlWebhookRepository()

        @asynccontextmanager
        async def _tx() -> AsyncIterator[Any]:
            async with pool.acquire() as conn:
                await conn.begin()
                tx = _MysqlTransaction(conn)
                try:
                    yield tx
                    if not tx.closed:
                        await tx.commit()
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise

        handle = EngineHandle(backend_name=backend_name, repo=repo, open_tx=_tx)
        yield handle
    finally:
        # Delete every delivery/subscription this handle created so the
        # shared live database does not accumulate rows across tests or
        # reruns (finding #2). Keyed on the per-test owner_id.
        try:
            if handle is not None and handle._owners:
                async with pool.acquire() as conn:
                    async with conn.cursor() as cur:
                        for owner_id in handle._owners:
                            await cur.execute(
                                "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                                "(SELECT id FROM webhook_subscriptions WHERE owner_id = %s)",
                                (owner_id,),
                            )
                            await cur.execute(
                                "DELETE FROM webhook_subscriptions WHERE owner_id = %s",
                                (owner_id,),
                            )
                    await conn.commit()
        except Exception as exc:  # noqa: BLE001 — teardown must not mask the test result
            _logger.warning(
                "webhook delivery contract teardown cleanup failed for %s "
                "(%d owner(s)); rows may remain in the live database: %s",
                handle.backend_name if handle is not None else backend_name,
                len(handle._owners) if handle is not None else 0,
                exc,
            )
        result = pool.close()
        if hasattr(result, "__await__"):
            await result
        await pool.wait_closed()


@asynccontextmanager
async def _oracle_handle(dsn: str) -> AsyncIterator[EngineHandle]:
    from mnemos.persistence.oracle import _OracleTransaction, create_oracle_pool
    from mnemos.persistence.oracle_helpers import _call
    from mnemos.persistence.oracle_webhooks import OracleWebhookRepository

    pool = await create_oracle_pool(dsn, min_size=1, max_size=2)
    # Schema provisioning and handle construction run inside the ``try``
    # so a setup failure still closes the pool (round-2 review finding
    # #5).
    handle: EngineHandle | None = None
    try:
        # Provision webhook schema (idempotent)
        from tests.webhook_schema_helpers import ensure_oracle_webhook_schema

        await ensure_oracle_webhook_schema(pool)

        repo: WebhookRepository = OracleWebhookRepository()

        @asynccontextmanager
        async def _tx() -> AsyncIterator[Any]:
            async with pool.acquire() as conn:
                tx = _OracleTransaction(conn)
                try:
                    yield tx
                    if not tx.closed:
                        await tx.commit()
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise

        handle = EngineHandle(backend_name="oracle", repo=repo, open_tx=_tx)
        yield handle
    finally:
        # Delete every delivery/subscription this handle created so the
        # shared live database does not accumulate rows across tests or
        # reruns (finding #2). Keyed on the per-test owner_id.
        try:
            if handle is not None and handle._owners:
                async with pool.acquire() as conn:
                    cur = conn.cursor()
                    try:
                        for owner_id in handle._owners:
                            await cur.execute(
                                "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                                "(SELECT id FROM webhook_subscriptions WHERE owner_id = :owner_id)",
                                {"owner_id": owner_id},
                            )
                            await cur.execute(
                                "DELETE FROM webhook_subscriptions WHERE owner_id = :owner_id",
                                {"owner_id": owner_id},
                            )
                    finally:
                        await _call(cur.close)
                    await conn.commit()
        except Exception as exc:  # noqa: BLE001 — teardown must not mask the test result
            _logger.warning(
                "webhook delivery contract teardown cleanup failed for %s "
                "(%d owner(s)); rows may remain in the live database: %s",
                handle.backend_name if handle is not None else "oracle",
                len(handle._owners) if handle is not None else 0,
                exc,
            )
        await pool.close()


@asynccontextmanager
async def _db2_handle(dsn: str) -> AsyncIterator[EngineHandle]:
    from types import SimpleNamespace as _NS

    from mnemos.persistence.db2 import Db2WebhookRepository, create_db2_pool
    from mnemos.persistence.oracle_helpers import _call

    pool = await create_db2_pool(dsn, min_size=1, max_size=2)
    # Schema provisioning and handle construction run inside the ``try``
    # so a setup failure still closes the pool (round-2 review finding
    # #5 — the Db2 schema error used to leak exactly this pool).
    handle: EngineHandle | None = None
    try:
        # Provision webhook schema (idempotent: the shared helper tolerates
        # SQLCODE -601 / SQLSTATE 42710 per statement, so re-provisioning
        # an already-provisioned database is a no-op).
        from tests.webhook_schema_helpers import ensure_db2_webhook_schema

        await ensure_db2_webhook_schema(pool)

        repo: WebhookRepository = Db2WebhookRepository()

        @asynccontextmanager
        async def _tx() -> AsyncIterator[Any]:
            async with pool.acquire() as conn:
                # ibm_db_dbi connections start a transaction implicitly (no begin())
                tx = _NS(conn=conn, closed=False)

                async def _commit() -> None:
                    tx.closed = True
                    await conn.commit()

                async def _rollback() -> None:
                    tx.closed = True
                    await conn.rollback()

                tx.commit = _commit  # type: ignore[attr-defined]
                tx.rollback = _rollback  # type: ignore[attr-defined]
                try:
                    yield tx
                    if not tx.closed:
                        await tx.commit()
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise

        handle = EngineHandle(backend_name="db2", repo=repo, open_tx=_tx)
        yield handle
    finally:
        # Delete every delivery/subscription this handle created so the
        # shared live database does not accumulate rows across tests or
        # reruns (finding #2). Keyed on the per-test owner_id.
        try:
            if handle is not None and handle._owners:
                async with pool.acquire() as conn:
                    # Db2 pool connections yield translation-layer cursors
                    # via a SYNC cursor() factory (unlike oracledb async,
                    # where cursor() is awaitable); _call adapts both.
                    cur = await _call(conn.cursor)
                    try:
                        for owner_id in handle._owners:
                            await cur.execute(
                                "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                                "(SELECT id FROM webhook_subscriptions WHERE owner_id = ?)",
                                (owner_id,),
                            )
                            await cur.execute(
                                "DELETE FROM webhook_subscriptions WHERE owner_id = ?",
                                (owner_id,),
                            )
                    finally:
                        await _call(cur.close)
                    await conn.commit()
        except Exception as exc:  # noqa: BLE001 — teardown must not mask the test result
            _logger.warning(
                "webhook delivery contract teardown cleanup failed for %s "
                "(%d owner(s)); rows may remain in the live database: %s",
                handle.backend_name if handle is not None else "db2",
                len(handle._owners) if handle is not None else 0,
                exc,
            )
        close = getattr(pool, "aclose", None) or getattr(pool, "close", None)
        if close is not None:
            result = close()
            if hasattr(result, "__await__"):
                await result


def _live_dsn(env_name: str) -> str | None:
    """The DSN for ONE engine arm, from its OWN environment variable.

    Round-2 review finding #2: the mysql and mariadb arms used to share a
    single ``_live_mysql_dsn()`` fallback (MYSQL first, then MARIADB),
    which ran the mysql arm against MariaDB when only
    ``MNEMOS_TEST_MARIADB`` was set, and ran the mariadb arm against
    MySQL when both were set. Each arm must resolve its own variable.
    """
    dsn = os.environ.get(env_name)
    return dsn or None


@pytest_asyncio.fixture
async def engine(request: Any, tmp_path: Any) -> AsyncIterator[EngineHandle]:
    """Yield a live delivery-lifecycle handle for the requested engine."""
    backend_name = request.param
    if backend_name == "sqlite":
        async with _sqlite_handle(tmp_path) as handle:
            yield handle
        return
    if backend_name == "postgres":
        if not os.environ.get(POSTGRES_DSN_ENV):
            pytest.skip(f"postgres engine not configured — set {POSTGRES_DSN_ENV} to run this arm")
        async with _postgres_handle() as handle:
            yield handle
        return
    if backend_name in ("mysql", "mariadb"):
        # Each arm reads its OWN DSN variable (round-2 review finding #2).
        dsn_env = MYSQL_DSN_ENVS[0] if backend_name == "mysql" else MYSQL_DSN_ENVS[1]
        dsn = _live_dsn(dsn_env)
        if dsn is None:
            pytest.skip(f"{backend_name} engine not configured — set {dsn_env} to run this arm")
        async with _mysql_handle(dsn, backend_name) as handle:
            yield handle
        return
    if backend_name == "oracle":
        pytest.importorskip("oracledb")
        if not os.environ.get(ORACLE_DSN_ENV):
            pytest.skip(f"oracle engine not configured — set {ORACLE_DSN_ENV} to run this arm")
        async with _oracle_handle(os.environ[ORACLE_DSN_ENV]) as handle:
            yield handle
        return
    if backend_name == "db2":
        pytest.importorskip("ibm_db_dbi")
        if not os.environ.get(DB2_DSN_ENV):
            pytest.skip(f"db2 engine not configured — set {DB2_DSN_ENV} to run this arm")
        async with _db2_handle(os.environ[DB2_DSN_ENV]) as handle:
            yield handle
        return
    raise AssertionError(f"unknown webhook delivery contract engine: {backend_name!r}")


_ALL_ENGINES = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")


def _engines():
    return pytest.mark.parametrize(
        "engine",
        [pytest.param(name, id=name) for name in _ALL_ENGINES],
        indirect=True,
    )


# ── the contract ──────────────────────────────────────────────────────


@_engines()
@pytest.mark.asyncio
async def test_claim_is_idempotent_across_workers(engine: EngineHandle) -> None:
    """A second worker on its own transaction cannot steal an unexpired lease."""
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    async with engine.open_tx() as tx:
        first = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=60,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert first is not None
        assert first.delivery.status in ("pending", "retrying")

    async with engine.open_tx() as tx:
        stolen = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-2"),
            lease_seconds=60,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert stolen is None


@_engines()
@pytest.mark.asyncio
async def test_claim_rejects_stale_writer_revision(engine: EngineHandle) -> None:
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    async with engine.open_tx() as tx:
        assert (
            await engine.repo.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-1"),
                lease_seconds=60,
                max_attempts=3,
                writer_revision=NEW_CODE_WRITER_REVISION + 1,
            )
            is None
        )


@_engines()
@pytest.mark.asyncio
async def test_retryable_failure_schedules_one_successor_then_exhausts(
    engine: EngineHandle,
) -> None:
    """One retryable failure advances the chain; the last attempt ends it.

    Retries continue the delivery chain on a fresh row whose ``attempt_num``
    is the abandoned attempt plus one (``next_attempt`` in finalize
    implementations), not a reset to 1.

    Round-2 review finding #3: the previous version stopped after
    finalizing attempt 1 and asserted only that the successor was
    ``pending`` — it never claimed or finalized that successor, so the
    exhaustion half of the contract ("exhaustion ends abandoned with no
    successor") went unverified. This version walks the whole chain: with
    ``max_attempts=2`` the successor (attempt 2) is itself the last
    allowed attempt, so finalizing it as a failure must exhaust the chain
    — applied, ``status == "abandoned"``, ``successor_delivery_id is
    None`` — and leave exactly two terminal rows, with no third attempt
    created.

    The successor is scheduled ``backoff_schedule[0]`` seconds out, so the
    test uses the minimum positive backoff (1s — finalize rejects
    non-positive delays) and waits ``_SUCCESSOR_DUE_WAIT_S`` before
    claiming it.
    """
    owner, event_type = _owner(), _event()
    backoff = [1]
    async with engine.open_tx() as tx:
        subscription_id = await _seed_subscription(
            engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine
        )
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    # Attempt 1 fails retryably: exactly one successor (attempt 2).
    async with engine.open_tx() as tx:
        claim = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim is not None
        result = await engine.repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            outcome=WebhookDeliveryOutcome(succeeded=False, response_status=500),
            max_attempts=2,
            backoff_schedule=backoff,
        )
        assert result.applied is True
        successor_id = result.successor_delivery_id
        assert successor_id is not None and successor_id != delivery_id

    async with engine.open_tx() as tx:
        deliveries = await engine.repo.list_deliveries(
            tx,
            subscription_id=subscription_id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        by_attempt = sorted(deliveries, key=lambda d: d.attempt_num)
        # Original attempt 1 is abandoned; the successor continues the chain
        # at attempt 2 with a later scheduled_at.
        assert [d.attempt_num for d in by_attempt] == [1, 2]
        assert by_attempt[0].status == "abandoned"
        assert by_attempt[0].superseded is True
        assert by_attempt[1].status == "pending"
        assert by_attempt[1].id == successor_id
        assert by_attempt[1].scheduled_at > by_attempt[0].scheduled_at

    # The successor sleeps for the 1s backoff; wait until it is due, then
    # walk it to exhaustion (round-2 review finding #3).
    await asyncio.sleep(_SUCCESSOR_DUE_WAIT_S)

    async with engine.open_tx() as tx:
        claim2 = await engine.repo.claim_delivery(
            tx,
            delivery_id=successor_id,
            lease_token=_tok("lease-2"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim2 is not None
        assert claim2.delivery.attempt_num == 2
        result2 = await engine.repo.finalize_delivery(
            tx,
            delivery_id=successor_id,
            lease_token=_tok("lease-2"),
            outcome=WebhookDeliveryOutcome(succeeded=False, response_status=500),
            max_attempts=2,
            backoff_schedule=backoff,
        )
        # Exhaustion: attempt 2 was the last allowed attempt, so the chain
        # ends HERE — abandoned, with no successor row.
        assert result2.applied is True
        assert result2.status == "abandoned"
        assert result2.successor_delivery_id is None

    async with engine.open_tx() as tx:
        deliveries = await engine.repo.list_deliveries(
            tx,
            subscription_id=subscription_id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        by_attempt = sorted(deliveries, key=lambda d: d.attempt_num)
        # Exactly the two rows, both terminal. The exhaustion path creates
        # no third attempt, and the last row is NOT marked superseded —
        # there is no newer peer for it to be superseded by (every engine
        # finalizes the exhausted attempt with superseded = 0).
        assert [d.attempt_num for d in by_attempt] == [1, 2]
        assert by_attempt[0].status == "abandoned"
        assert by_attempt[0].superseded is True
        assert by_attempt[1].status == "abandoned"
        assert by_attempt[1].superseded is False


@_engines()
@pytest.mark.asyncio
async def test_claim_is_gated_by_max_attempts(engine: EngineHandle) -> None:
    """``max_attempts`` gates EVERY claim path (contract item 2).

    Round-2 review finding #3: nothing previously attempted to claim a
    delivery whose ``attempt_num`` exceeds ``max_attempts``. This test
    builds a chain to attempt 2, waits for the successor to become due,
    then varies ONLY ``max_attempts``:

    * the batch path (``claim_due_deliveries``) with ``max_attempts=1``
      must not return the due attempt-2 row;
    * the single-row path (``claim_delivery``) with ``max_attempts=1``
      must return ``None`` for the very same row, and the immediately
      following claim with ``max_attempts=2`` must succeed — proving the
      ``None`` came from the attempt fence, not from scheduling, the
      lease, or the revision fence.
    """
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    # Build the chain to attempt 2 so a row with attempt_num > 1 exists.
    async with engine.open_tx() as tx:
        claim = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim is not None
        result = await engine.repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            outcome=WebhookDeliveryOutcome(succeeded=False, response_status=500),
            max_attempts=2,
            backoff_schedule=[1],
        )
        assert result.applied is True
        successor_id = result.successor_delivery_id
        assert successor_id is not None

    # The successor is due after the 1s backoff; claim nothing with the
    # fence set below its attempt_num.
    await asyncio.sleep(_SUCCESSOR_DUE_WAIT_S)

    async with engine.open_tx() as tx:
        gated_batch = await engine.repo.claim_due_deliveries(
            tx,
            lease_token=_tok("lease-batch-gated"),
            limit=10,
            lease_seconds=60,
            max_attempts=1,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        # The only live row in this owner's scope is the attempt-2
        # successor; attempt 1 is already abandoned. The attempt fence
        # (attempt_num > max_attempts) must gate it out of the batch.
        assert [c.delivery.id for c in gated_batch] == []

    async with engine.open_tx() as tx:
        # Same row, same moment — only max_attempts differs.
        gated = await engine.repo.claim_delivery(
            tx,
            delivery_id=successor_id,
            lease_token=_tok("lease-2"),
            lease_seconds=60,
            max_attempts=1,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert gated is None
        allowed = await engine.repo.claim_delivery(
            tx,
            delivery_id=successor_id,
            lease_token=_tok("lease-2"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert allowed is not None
        assert allowed.delivery.attempt_num == 2


@_engines()
@pytest.mark.asyncio
async def test_success_is_terminal_and_converges_duplicates(engine: EngineHandle) -> None:
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    async with engine.open_tx() as tx:
        claim = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=60,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim is not None
        result = await engine.repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            outcome=WebhookDeliveryOutcome(succeeded=True, response_status=200),
            max_attempts=3,
            backoff_schedule=[60, 120],
        )
        assert result.applied is True
        assert result.status == "succeeded"

    # A duplicate/racing finalize with a stale lease token must converge
    # rather than re-apply (round-2 review finding #6): the success
    # UPDATE's lease fence no longer matches (the winning finalize cleared
    # the lease and terminalized the row), so the duplicate must come back
    # unapplied — no status, no successor — and must not touch the
    # succeeded row.
    async with engine.open_tx() as tx:
        duplicate = await engine.repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-duplicate"),
            outcome=WebhookDeliveryOutcome(succeeded=True, response_status=200),
            max_attempts=3,
            backoff_schedule=[60, 120],
        )
        assert duplicate.applied is False
        assert duplicate.status is None
        assert duplicate.successor_delivery_id is None

    async with engine.open_tx() as tx:
        rows = await engine.repo.list_deliveries(
            tx,
            subscription_id=(
                await engine.repo.list_subscriptions(
                    tx, owner_id=owner, namespace="default", include_revoked=False, limit=10
                )
            )[0].id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        # Convergence: exactly one row for the chain, still succeeded with
        # the winning outcome — the duplicate added and changed nothing.
        assert len(rows) == 1
        assert rows[0].status == "succeeded"
        assert rows[0].response_status == 200

    async with engine.open_tx() as tx:
        assert (
            await engine.repo.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-2"),
                lease_seconds=60,
                max_attempts=3,
                writer_revision=NEW_CODE_WRITER_REVISION,
            )
            is None
        )
        stored = await engine.repo.store_delivery_response_body(
            tx, delivery_id=delivery_id, response_body=json.dumps({"ok": True})
        )
        assert stored is True


@_engines()
@pytest.mark.asyncio
async def test_batch_claim_limit_is_honored(engine: EngineHandle) -> None:
    """``claim_due_deliveries`` returns at most ``limit`` rows, even when
    more are due (finding #5): seed ``limit + 2`` due deliveries and assert
    the claim returns exactly ``limit`` — a claim that ignored the limit
    (or returned every due row) would fail here.

    Contract item 7 (``limit <= 0`` claims nothing) is checked against the
    SAME populated table, not an empty one (round-3 review finding #2). An
    empty database makes the check vacuous: an implementation that ignored
    ``limit`` entirely, or read ``0`` as "unlimited", would still return
    ``[]`` from a table with no due rows and pass. Seeding first means a
    non-positive limit is the ONLY thing that can keep the claim empty, so
    ``[]`` here is real evidence and a leaky implementation fails.
    """
    owner, event_type = _owner(), _event()
    limit = 3
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        # Seed more due deliveries than the limit so an implementation that
        # ignored the limit would return more than ``limit`` rows.
        for _ in range(limit + 2):
            await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

        # Contract item 7: a non-positive limit claims nothing, even though
        # ``limit + 2`` rows are due and claimable right now. Both zero and
        # a negative limit are covered — ``limit < 0`` was previously
        # untested, and ``limit <= 0`` is the guard every engine spells.
        for non_positive in (0, -1):
            assert (
                await engine.repo.claim_due_deliveries(
                    tx,
                    lease_token=_tok(f"lease-batch-{non_positive}"),
                    limit=non_positive,
                    lease_seconds=60,
                    max_attempts=3,
                    writer_revision=NEW_CODE_WRITER_REVISION,
                )
                == []
            ), f"limit={non_positive} must claim nothing while {limit + 2} rows are due"

        claimed = await engine.repo.claim_due_deliveries(
            tx,
            lease_token=_tok("lease-batch"),
            limit=limit,
            lease_seconds=60,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert isinstance(claimed, list)
        assert len(claimed) == limit
        # A second claim with the same limit returns the remaining rows,
        # proving the first claim actually consumed exactly ``limit``.
        remaining = await engine.repo.claim_due_deliveries(
            tx,
            lease_token=_tok("lease-batch-2"),
            limit=limit,
            lease_seconds=60,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert isinstance(remaining, list)
        assert len(remaining) == 2


@_engines()
@pytest.mark.asyncio
async def test_repair_never_steals_an_unexpired_lease(engine: EngineHandle) -> None:
    """Repair never terminalizes a row whose lease is still live.

    Round-2 review finding #4: the previous version claimed a single row
    with NO obsolete chain peer, so the row was not repair-eligible at
    all — an implementation that dropped the lease predicate (or
    unconditionally returned 0) still passed. This version makes the
    claimed row genuinely obsolete first by inserting a newer chain peer
    (``_insert_chain_peer_row``), so the ONLY thing standing between the
    row and a repair sweep is its unexpired lease.
    """
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        subscription_id = await _seed_subscription(
            engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine
        )

    async with engine.open_tx() as tx:
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)
        base = (
            await engine.repo.list_deliveries(
                tx,
                subscription_id=subscription_id,
                owner_id=owner,
                namespace="default",
                limit=10,
            )
        )[0]
        claim = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=3600,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim is not None
        # Make the leased row obsolete: a newer attempt in the same chain
        # exists, so a repair sweep without the lease predicate would
        # terminalize this row and fail the assertion below.
        await _insert_chain_peer_row(
            engine,
            tx,
            delivery_id=str(uuid.uuid4()),
            subscription_id=subscription_id,
            event_type=event_type,
            payload=base.payload,
            payload_hash=base.payload_hash,
            attempt_num=base.attempt_num + 1,
        )
        repaired = await engine.repo.repair_delivery_chains(tx)
        assert isinstance(repaired, int)
        # The unexpired lease is the only thing protecting the row: the
        # sweep must leave BOTH rows alone (the leased one is fenced, the
        # newer peer is not obsolete).
        assert repaired == 0
        after = await engine.repo.list_deliveries(
            tx,
            subscription_id=subscription_id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        leased = next(d for d in after if d.id == delivery_id)
        assert leased.status == "retrying"
        assert leased.lease_token == _tok("lease-1")
        assert leased.lease_expires_at is not None
        assert leased.superseded is False


@_engines()
@pytest.mark.asyncio
async def test_repair_terminalizes_unleased_obsolete_rows(engine: EngineHandle) -> None:
    """Repair terminalizes unleased live rows made obsolete by a chain peer.

    Contract item 6, behavioral (round-2 review finding #4): the lease
    fence alone is half the contract — the sweep must actually do its job
    on the rows it is allowed to touch. A live, unleased attempt-1 row
    with a newer chain peer present is terminalized (abandoned,
    superseded, lease cleared), while the newest row of the chain is left
    untouched.

    The peer row is inserted directly (``_insert_chain_peer_row``): the
    repository API cannot produce a live-obsolete row on its own, because
    finalizing an attempt terminalizes it in the same step that creates
    its successor.
    """
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        subscription_id = await _seed_subscription(
            engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine
        )

    async with engine.open_tx() as tx:
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)
        base = (
            await engine.repo.list_deliveries(
                tx,
                subscription_id=subscription_id,
                owner_id=owner,
                namespace="default",
                limit=10,
            )
        )[0]
        peer_id = str(uuid.uuid4())
        await _insert_chain_peer_row(
            engine,
            tx,
            delivery_id=peer_id,
            subscription_id=subscription_id,
            event_type=event_type,
            payload=base.payload,
            payload_hash=base.payload_hash,
            attempt_num=base.attempt_num + 1,
        )
        repaired = await engine.repo.repair_delivery_chains(tx)
        assert isinstance(repaired, int)
        # The count is DB-wide; the suite keeps the target database clean
        # per test, but the row-state assertions below are the real proof
        # that the sweep ran (an implementation returning 0 unconditionally
        # fails them).
        assert repaired >= 1
        after = await engine.repo.list_deliveries(
            tx,
            subscription_id=subscription_id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        obsolete = next(d for d in after if d.id == delivery_id)
        peer = next(d for d in after if d.id == peer_id)
        # The obsolete unleased row is terminalized and marked superseded.
        assert obsolete.status == "abandoned"
        assert obsolete.superseded is True
        assert obsolete.lease_token is None
        # The newest row of the chain is not obsolete and must survive.
        assert peer.status == "pending"
        assert peer.superseded is False


@_engines()
@pytest.mark.asyncio
async def test_policy_inputs_are_validated(engine: EngineHandle) -> None:
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)
        with pytest.raises(ValueError):
            await engine.repo.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-1"),
                lease_seconds=0,
                max_attempts=3,
                writer_revision=NEW_CODE_WRITER_REVISION,
            )
        with pytest.raises(ValueError):
            await engine.repo.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-1"),
                lease_seconds=60,
                max_attempts=0,
                writer_revision=NEW_CODE_WRITER_REVISION,
            )
        with pytest.raises(ValueError):
            await engine.repo.finalize_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-1"),
                outcome=WebhookDeliveryOutcome(succeeded=False, response_status=500),
                max_attempts=3,
                backoff_schedule=[60],
            )


@_engines()
@pytest.mark.asyncio
async def test_response_body_write_preserves_chain_state(engine: EngineHandle) -> None:
    """The audit-only body write leaves status, lease, and chain fields alone."""
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    async with engine.open_tx() as tx:
        before = (
            await engine.repo.list_deliveries(
                tx,
                subscription_id=(
                    await engine.repo.list_subscriptions(
                        tx, owner_id=owner, namespace="default", include_revoked=False, limit=10
                    )
                )[0].id,
                owner_id=owner,
                namespace="default",
                limit=10,
            )
        )[0]
        stored = await engine.repo.store_delivery_response_body(
            tx, delivery_id=delivery_id, response_body=json.dumps({"ok": True})
        )
        assert stored is True
        after = (
            await engine.repo.list_deliveries(
                tx,
                subscription_id=before.subscription_id,
                owner_id=owner,
                namespace="default",
                limit=10,
            )
        )[0]
        assert after.response_body == json.dumps({"ok": True})
        assert after.status == before.status
        assert after.attempt_num == before.attempt_num
        assert after.superseded == before.superseded
        assert after.lease_token == before.lease_token
        # The audit write must not reschedule or otherwise touch the chain:
        # scheduled_at, payload identity, outcome fields, and timestamps stay put.
        assert after.scheduled_at == before.scheduled_at
        assert after.payload == before.payload
        assert after.payload_hash == before.payload_hash
        assert after.response_status == before.response_status
        assert after.error == before.error
        assert after.delivered_at == before.delivered_at
        assert after.status_updated_at == before.status_updated_at


@_engines()
@pytest.mark.asyncio
async def test_successor_claim_waits_for_schedule(engine: EngineHandle) -> None:
    """A future-scheduled successor is not claimable until it is due."""
    owner, event_type = _owner(), _event()
    async with engine.open_tx() as tx:
        await _seed_subscription(engine.repo, tx, owner_id=owner, event_type=event_type, handle=engine)
        delivery_id = await _dispatch_one(engine.repo, tx, event_type, owner_id=owner)

    async with engine.open_tx() as tx:
        claim = await engine.repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert claim is not None
        result = await engine.repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token=_tok("lease-1"),
            outcome=WebhookDeliveryOutcome(succeeded=False, response_status=500),
            max_attempts=2,
            backoff_schedule=[3600, 7200],
        )
        assert result.applied is True
        successor_id = result.successor_delivery_id
        assert successor_id is not None

    async with engine.open_tx() as tx:
        early = await engine.repo.claim_delivery(
            tx,
            delivery_id=successor_id,
            lease_token=_tok("lease-2"),
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert early is None
        # The batch path agrees: nothing due while the successor sleeps,
        # and the row still waits in pending with its future schedule intact.
        due = await engine.repo.claim_due_deliveries(
            tx,
            lease_token=_tok("lease-batch"),
            limit=5,
            lease_seconds=60,
            max_attempts=2,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
        assert [c.delivery.id for c in due] == []
        rows = await engine.repo.list_deliveries(
            tx,
            subscription_id=(
                await engine.repo.list_subscriptions(
                    tx, owner_id=owner, namespace="default", include_revoked=False, limit=10
                )
            )[0].id,
            owner_id=owner,
            namespace="default",
            limit=10,
        )
        successor = next(d for d in rows if d.id == successor_id)
        assert successor.status == "pending"
        assert successor.superseded is False
        assert successor.scheduled_at > datetime.now(timezone.utc)


_SQL_ENGINES = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")


def _webhook_repo_class(engine_name: str) -> type:
    """The webhook repository class shipped for one engine name."""
    if engine_name == "sqlite":
        from mnemos.persistence.sqlite import SqliteWebhookRepository

        return SqliteWebhookRepository
    if engine_name == "postgres":
        from mnemos.persistence.postgres import PostgresWebhookRepository

        return PostgresWebhookRepository
    if engine_name == "mysql":
        from mnemos.persistence.mysql import MysqlWebhookRepository

        return MysqlWebhookRepository
    if engine_name == "mariadb":
        from mnemos.persistence.mariadb import MariadbWebhookRepository

        return MariadbWebhookRepository
    if engine_name == "oracle":
        from mnemos.persistence.oracle_webhooks import OracleWebhookRepository

        return OracleWebhookRepository
    if engine_name == "db2":
        from mnemos.persistence.db2 import Db2WebhookRepository

        return Db2WebhookRepository
    raise AssertionError(f"unknown webhook delivery contract engine: {engine_name!r}")


def _sql_literals_of(method: object) -> str:
    """Join every string literal passed to a call inside *method*'s body.

    Round-2 review finding #6: inspecting the raw method SOURCE let Python
    code masquerade as SQL — the old ``WHERE\\s+(.*)`` with ``re.DOTALL``
    matched the entire remainder of the method (comments, bind tuples,
    control flow) instead of just the UPDATE statement, and only one
    engine was ever checked. Parsing the source with ``ast`` and
    collecting only the literals that are CALL ARGUMENTS keeps Python
    code out of the "SQL" text, so the WHERE region captured from it is
    bounded by the SQL itself. Implicit concatenation of adjacent
    literals is already merged into one constant by the parser.

    One deliberate over-collection remains: a method docstring is an
    ``ast.Expr(ast.Constant)`` statement, not a call argument, so a
    docstring that names a column (e.g. the ``response_body`` docstring
    on ``store_delivery_response_body``) WILL appear in the joined text.
    The checks below tolerate that because they assert on the SQL
    statement's own structure (the UPDATE..SET..WHERE match and the
    SET/WHERE clause contents), which a docstring cannot satisfy — it
    can only add inert words around the match, never forge one.
    """
    import ast
    import inspect
    import textwrap

    def _descend(node: ast.AST, out: list[str]) -> None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            out.append(node.value)
            return
        if isinstance(node, ast.Call):
            # Collected when ast.walk visits this Call as a node of its
            # own; do not descend here (avoids double-collection).
            return
        if isinstance(node, ast.Dict):
            # Bind dictionaries like ``{"id": ...}``: the KEYS are
            # parameter names, not SQL — values only.
            for value in node.values:
                _descend(value, out)
            return
        for child in ast.iter_child_nodes(node):
            _descend(child, out)

    tree = ast.parse(textwrap.dedent(inspect.getsource(method)))
    parts: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for sub in list(node.args) + [kw.value for kw in node.keywords]:
                _descend(sub, parts)
    return " ".join(parts)


@pytest.mark.parametrize("engine_name", _SQL_ENGINES)
def test_response_body_update_sql_touches_only_body_column(engine_name: str) -> None:
    """The body-write UPDATE assigns exactly one column: ``response_body``.

    Checked on all six engines (round-2 review finding #6): the previous
    version inspected only ``SqliteWebhookRepository`` while the module
    contract claims "every engine". mariadb inherits the mysql methods
    and db2 the oracle ones, so ``inspect.getsource`` resolves to the
    defining parent — the check still pins the SQL each engine actually
    ships, and would catch an engine-specific override that broke the
    contract.
    """
    import re

    cls = _webhook_repo_class(engine_name)
    sql = _sql_literals_of(cls.store_delivery_response_body)
    updates = re.findall(
        r"UPDATE\s+webhook_deliveries(?:\s+(?:AS\s+)?\w+)?\s+SET\s+(.*?)\s+WHERE",
        sql,
        re.IGNORECASE,
    )
    assert updates, f"expected an UPDATE ... SET ... WHERE in {cls.__name__}.store_delivery_response_body"
    for clause in updates:
        assigned = [part.split("=")[0].strip().lower() for part in clause.split(",")]
        assert assigned == ["response_body"], (engine_name, assigned)


@pytest.mark.parametrize("engine_name", _SQL_ENGINES)
def test_repair_sweep_sql_skips_unexpired_leases(engine_name: str) -> None:
    """The repair UPDATE's WHERE clause requires an expired (or absent)
    lease to touch a row (finding #4), on every engine (finding #6).

    The prior version only checked that the strings ``lease_expires_at``
    and ``abandoned`` appear *somewhere* in the method source — both also
    occur in the SET clause and comments. This version captures the WHERE
    region from the method's SQL literals only (see ``_sql_literals_of``),
    so it is bounded by the UPDATE statement, and requires the lease
    predicate (``lease_token IS NULL`` OR an expired ``lease_expires_at``)
    to be present *inside the WHERE clause* — on all six engines,
    including Db2, whose sweep is a searched UPDATE with no correlation
    name on the target table (Db2 LUW rejects one there).
    """
    import re

    cls = _webhook_repo_class(engine_name)
    sql = _sql_literals_of(cls.repair_delivery_chains)
    m = re.search(
        r"UPDATE\s+webhook_deliveries(?:\s+(?:AS\s+)?\w+)?\s+SET\s+(.*?)\s+WHERE\s+(.*)",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    assert m, f"expected an UPDATE webhook_deliveries ... SET ... WHERE " f"in {cls.__name__}.repair_delivery_chains"
    set_clause, where_clause = m.group(1), m.group(2)
    # The SET clause terminalizes to abandoned and clears the lease.
    assert "abandoned" in set_clause, (engine_name, set_clause)
    # The WHERE clause must gate on the lease: either no lease token, or an
    # expired lease_expires_at.
    assert "lease_token" in where_clause and "IS NULL" in where_clause, (
        engine_name,
        where_clause,
    )
    assert "lease_expires_at" in where_clause, (engine_name, where_clause)


def test_all_six_engines_expose_the_lifecycle() -> None:
    """Every shipped engine exposes the full delivery-lifecycle surface.

    Covers all six repository classes (sqlite, postgres, mysql, mariadb,
    oracle, db2) — finding #3. The prior version omitted
    ``PostgresWebhookRepository`` even though the test name, docstring and
    CHANGELOG all claim "every engine"; Postgres is the engine the others
    were mirrored from, so leaving it out hid regressions in the reference
    implementation.

    The check is stronger than bare method identity (finding #3): a method
    counts as implemented only if it is defined somewhere in the class MRO
    *other than the ABC itself*. That rules out a subclass that merely
    inherits the ABC's ``NotImplementedError`` stub — which the old
    ``method is not getattr(ABC, method)`` identity check would have passed
    only when the stub happened to differ, but which this MRO check
    tightens by requiring a concrete defining frame.
    """
    from mnemos.persistence.base import WebhookRepository

    lifecycle = (
        "claim_delivery",
        "claim_due_deliveries",
        "guard_delivery_claim",
        "release_delivery_claim",
        "finalize_delivery",
        "store_delivery_response_body",
        "repair_delivery_chains",
    )
    for method in lifecycle:
        assert callable(getattr(WebhookRepository, method, None)), method

    from mnemos.persistence.db2 import Db2WebhookRepository
    from mnemos.persistence.mariadb import MariadbWebhookRepository
    from mnemos.persistence.mysql import MysqlWebhookRepository
    from mnemos.persistence.oracle_webhooks import OracleWebhookRepository
    from mnemos.persistence.postgres import PostgresWebhookRepository
    from mnemos.persistence.sqlite import SqliteWebhookRepository

    for cls in (
        SqliteWebhookRepository,
        PostgresWebhookRepository,
        MysqlWebhookRepository,
        MariadbWebhookRepository,
        OracleWebhookRepository,
        Db2WebhookRepository,
    ):
        # Every lifecycle method must be concretely defined by a class in
        # this engine's MRO that is NOT the WebhookRepository ABC — so an
        # inherited NotImplementedError stub fails here.
        for method in lifecycle:
            defining = None
            for klass in cls.__mro__:
                if klass is WebhookRepository:
                    continue
                if method in klass.__dict__:
                    defining = klass
                    break
            assert defining is not None, (
                f"{cls.__name__}.{method} is not concretely implemented "
                f"outside the ABC (would raise NotImplementedError)"
            )
        assert not getattr(cls, "__abstractmethods__", frozenset()), cls.__name__


@pytest.mark.asyncio
async def test_delivery_claim_timestamps_are_timezone_aware_fake(tmp_path: Any) -> None:
    """Claim records carry timezone-aware timestamps on the reference engine."""
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "claim-tz.sqlite3", SimpleNamespace())
    await backend.open()
    try:
        repo = backend.webhooks
        owner, event_type = _owner(), _event()
        async with backend.transactional() as tx:
            await _seed_subscription(repo, tx, owner_id=owner, event_type=event_type)
            delivery_id = await _dispatch_one(repo, tx, event_type, owner_id=owner)
        async with backend.transactional() as tx:
            claim = await repo.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=_tok("lease-tz"),
                lease_seconds=60,
                max_attempts=3,
                writer_revision=NEW_CODE_WRITER_REVISION,
            )
            assert claim is not None
            assert claim.lease_expires_at.tzinfo is not None
            assert claim.claim_db_now.tzinfo is not None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_owner_scoped_teardown_cleanup_deletes_seeded_rows(tmp_path: Any) -> None:
    """The owner-scoped DELETE the live handles run on teardown actually
    removes the rows it targets (reviewer: "confirm cleanup actually deletes
    rows").

    The live arms (postgres/mysql/mariadb/oracle/db2) skip without a DSN, so
    this exercises the *same* owner-tracking + DELETE contract the handles
    use against a real SQLite database that always runs: seed a
    subscription and a delivery under a tracked ``owner_id``, run the exact
    ``DELETE ... WHERE subscription_id IN (SELECT id FROM
    webhook_subscriptions WHERE owner_id = ?)`` statements the live handles
    issue, and assert both tables are left empty for that owner while a
    second owner's rows are untouched. This proves the leak-prevention
    guarantee holds, not just that the SQL text exists.
    """
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "teardown-cleanup.sqlite3", SimpleNamespace())
    await backend.open()
    try:
        repo = backend.webhooks
        handle = EngineHandle(backend_name="sqlite", repo=repo, open_tx=backend.transactional)
        owner, event_type = _owner(), _event()
        # Track the owner exactly as the live _seed_subscription path does.
        async with backend.transactional() as tx:
            await _seed_subscription(repo, tx, owner_id=owner, event_type=event_type, handle=handle)
            await _dispatch_one(repo, tx, event_type, owner_id=owner)
        assert handle._owners == {owner}, "owner tracking did not record the seeded owner"

        # A second owner whose rows must survive the cleanup.
        other = _owner()
        async with backend.transactional() as tx:
            await _seed_subscription(repo, tx, owner_id=other, event_type=event_type)
            await _dispatch_one(repo, tx, event_type, owner_id=other)

        async def _counts(owner_id: str) -> tuple[int, int]:
            async with backend.transactional() as tx:
                subs = await repo.list_subscriptions(
                    tx, owner_id=owner_id, namespace="default", include_revoked=False, limit=100
                )
                # list_deliveries requires a concrete subscription_id; with no
                # subscriptions for this owner there are, by construction, no
                # deliveries either, so report (0 subs, 0 deliveries).
                if not subs:
                    return 0, 0
                delivs = await repo.list_deliveries(
                    tx,
                    subscription_id=subs[0].id,
                    owner_id=owner_id,
                    namespace="default",
                    limit=100,
                )
            return len(subs), len(delivs)

        before_mine = await _counts(owner)
        before_other = await _counts(other)
        assert before_mine == (1, 1), before_mine
        assert before_other == (1, 1), before_other

        # Run the EXACT owner-scoped DELETE the live handles issue on
        # teardown (SQLite positional ``?`` bind, same shape as the Db2 arm).
        # The transactional context manager commits on clean exit. Use the
        # backend's own ``_execute`` helper so the sync sqlite3 cursor is
        # driven the same way the repository drives it.
        from mnemos.persistence.sqlite import _execute

        async with backend.transactional() as tx:
            conn = repo._conn(tx)
            for owner_id in handle._owners:
                await _execute(
                    conn,
                    "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                    "(SELECT id FROM webhook_subscriptions WHERE owner_id = ?)",
                    (owner_id,),
                )
                await _execute(
                    conn,
                    "DELETE FROM webhook_subscriptions WHERE owner_id = ?",
                    (owner_id,),
                )

        after_mine = await _counts(owner)
        after_other = await _counts(other)
        # The tracked owner's rows are gone; the untracked owner's rows remain.
        assert after_mine == (0, 0), after_mine
        assert after_other == before_other, after_other
    finally:
        await backend.close()
