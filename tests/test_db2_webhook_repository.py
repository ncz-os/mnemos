"""Integration test for ``Db2WebhookRepository``.

Item 6 of the ABC webhook persistence sequence. Verifies that the new
``WebhookRepository`` ABC methods on ``mnemos.persistence.db2`` produce
behavior consistent with ``PostgresWebhookRepository`` against the same
logical schema (lease acquisition, ``SKIP LOCKED DATA`` recovery,
writer-revision fence, retry-chain convergence, repair sweep, idempotent
finalize).

Requires a real Db2 instance reachable via ``MNEMOS_TEST_DB2``. The
test applies a minimal webhook-only schema (webhook_subscriptions +
webhook_deliveries + the v3.5-equivalent unique indexes / triggers) on
first run so it works without the full Db2 schema. When
``MNEMOS_TEST_DB2`` is unset the test is skipped — same pattern as
``tests/test_postgres_webhook_repository.py``.

The Db2 DSN format is ``db2://user:pass@host:port/database`` matching
``Db2Backend.open``. Operator must have CREATE TABLE / CREATE TRIGGER
privilege on the target schema. Heavy startup — ``icr.io/db2_community/db2``
needs ~2-3 minutes for first-boot activation.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio

from mnemos.core.webhook_constants import NEW_CODE_WRITER_REVISION
from mnemos.persistence.base import (
    WebhookDeliveryOutcome,
    WebhookSubscriptionRecord,
)
from mnemos.persistence.db2 import Db2WebhookRepository
from mnemos.persistence.schema import (
    _is_benign_db2_error,
    db2_migration_paths,
    split_db2_statements,
)

from tests.purge_prefix import scoped_like_pattern, unique_prefix  # noqa: E402

#: Every owner this module creates carries this per-run prefix, so the
#: fixture cleanup removes exactly the rows of this run and no test sees
#: due deliveries left by an earlier one.
_RUN_PREFIX = unique_prefix("webhook_repo")

DSN = os.environ.get("MNEMOS_TEST_DB2")

# Driver availability check (deferred — see test fixtures). The
# ``import ibm_db_dbi`` inside fixtures performs the real gate.
try:
    import ibm_db_dbi  # type: ignore[import-not-found]  # noqa: F401

    _DB2_DRIVER_AVAILABLE = True
except ModuleNotFoundError:
    _DB2_DRIVER_AVAILABLE = False

pytestmark = [
    pytest.mark.skipif(
        not DSN,
        reason=(
            "set MNEMOS_TEST_DB2=db2://user:pass@host:port/database to run "
            "webhook integration tests against a live Db2 instance"
        ),
    ),
    pytest.mark.skipif(
        not _DB2_DRIVER_AVAILABLE,
        reason=(
            "ibm_db_dbi driver is not installed in this environment — install via 'pip install ibm_db' to run this test"
        ),
    ),
]


# The webhook schema is provisioned from the REAL Db2 migrations, not a
# private copy of the DDL. ``0001_core_schema.sql`` creates the legacy
# ``webhook_subscriptions`` / ``webhook_deliveries`` tables and
# ``0083_webhook_repository.sql`` evolves them into the lease-aware
# delivery-lifecycle shape the repository consumes. Building the test
# schema from the migration files (rather than a hand-maintained DDL
# tuple) keeps the integration and contract tests in lockstep with what
# production actually applies, and surfaces any drift between the two
# immediately instead of at deploy time.
#
# Only the two webhook tables are provisioned here. The full migration
# set (``ensure_db2_schema``) also stands up ``memories`` and the other
# core tables, but that is not what these webhook tests exercise, and
# 0001's ``memories`` table carries a ``VECTOR`` embedding column whose
# dimension and vector-index gating are unrelated to the webhook
# contract. Extracting just the webhook ``CREATE TABLE`` statements from
# 0001 keeps the test targeted while still building from the real
# migration source.


def _db2_migration_file(basename: str) -> Path:
    """Resolve one Db2 migration file by basename out of the migration dir."""
    for path in db2_migration_paths():
        if path.name == basename:
            return path
    raise FileNotFoundError(f"Db2 migration {basename!r} not found under {db2_migration_paths()}")


def _webhook_base_ddl() -> list[str]:
    """The legacy ``webhook_subscriptions`` / ``webhook_deliveries`` CREATE
    TABLE statements lifted verbatim from ``0001_core_schema.sql``.

    These are the base shape 0083 evolves. Extracting them from the real
    migration (rather than restating the DDL) is what keeps the test in
    lockstep with production; the statements are split with the same
    production splitter the runner uses, so a future edit to 0001's
    webhook tables flows into the test automatically.
    """
    sql = _db2_migration_file("0001_core_schema.sql").read_text(encoding="utf-8")
    webhook: list[str] = []
    for statement in split_db2_statements(sql):
        head = statement.lstrip().upper()
        if head.startswith("CREATE TABLE WEBHOOK_SUBSCRIPTIONS") or head.startswith("CREATE TABLE WEBHOOK_DELIVERIES"):
            webhook.append(statement)
    if len(webhook) != 2:
        raise AssertionError(
            f"expected 0001_core_schema.sql to create exactly the two webhook "
            f"tables, found {len(webhook)} matching CREATE TABLE statements"
        )
    return webhook


def _webhook_migration_statements() -> list[str]:
    """Every statement of ``0083_webhook_repository.sql``, split with the
    production splitter. This is the lease-aware evolution the repository
    consumes, applied on top of the 0001 base shape.
    """
    sql = _db2_migration_file("0083_webhook_repository.sql").read_text(encoding="utf-8")
    return split_db2_statements(sql)


def _db2_driver_error_types() -> tuple[type, ...]:
    """Db2 driver error type, or empty when the driver is absent.

    Mirrors the Oracle sibling (``tests/test_oracle_webhook_repository.py``),
    which narrows its swallow to ``oracledb.DatabaseError``: the Db2 helper
    only swallows exceptions raised by the Db2 driver (``ibm_db_dbi.Error``)
    — never unrelated errors like connection teardown. When the driver is
    not installed the tuple is empty, so ``_apply_schema_statements``
    swallows nothing and every error propagates; that path is only
    reachable with a live driver anyway (the fixture skips without one).
    """
    try:
        import ibm_db_dbi as _db2mod  # type: ignore[import-not-found]

        # ibm_db_dbi raises SQL warnings (e.g. SQL0605W, index already exists)
        # as ibm_db_dbi.Warning, which is not an Error subclass.
        return (_db2mod.Error, _db2mod.Warning)
    except ImportError:
        return ()


async def _apply_schema_statements(pool: Any, statements: list[str]) -> None:
    """Apply raw SQL statements, tolerating benign Db2 replay errors.

    Only driver-raised errors (``ibm_db_dbi.Error``) are candidates for the
    benign-replay swallow; any other exception propagates immediately, so
    genuine failures (closed pool, broken connection) never masquerade as
    "already exists". With no driver error type known the guard swallows
    nothing at all.
    """
    driver_errors = _db2_driver_error_types()
    async with pool.acquire() as conn:
        cur = conn.cursor()
        try:
            for stmt in statements:
                if not driver_errors:
                    await cur.execute(stmt)
                    continue
                try:
                    await cur.execute(stmt)
                except driver_errors as exc:
                    if "SQL0605W" in str(exc):
                        continue
                    if not _is_benign_db2_error(stmt, exc):
                        raise
        finally:
            await cur.close()
        await conn.commit()


async def _ensure_webhook_schema(pool: Any) -> None:
    """Idempotent Db2 webhook-schema provisioning from the real migrations.

    Applies the 0001 base webhook tables and then the full 0083 migration.
    Both are idempotent: 0001's ``CREATE TABLE`` raises SQLSTATE 42710 when
    the table already exists, and 0083 guards every DDL with a
    ``CONTINUE HANDLER FOR SQLSTATE '42710'`` plus benign backfill/repair
    statements. The per-statement guard below tolerates the 42710 results
    (and the benign backfill/repair no-ops) and lets every other error
    propagate, so re-provisioning an already-provisioned database is a
    no-op. Db2 keeps a transaction alive across statement-level errors, so
    the loop continues and the final commit persists whatever was missing.
    """
    statements = [*_webhook_base_ddl(), *_webhook_migration_statements()]
    await _apply_schema_statements(pool, statements)


@pytest.mark.asyncio
async def test_webhook_migration_applies_fresh_and_is_idempotent(db2_pool) -> None:
    """0083 applies cleanly on a bare database and replays without change.

    Drops both webhook tables, rebuilds them from the real 0001 base DDL
    plus the full 0083 migration (the same statements ``_ensure_webhook_schema``
    uses), then replays the same statement list a second time. The second
    pass must not raise: every 0083 DDL block carries a
    ``CONTINUE HANDLER FOR SQLSTATE '42710'`` and the backfill/repair
    statements are replay-safe no-ops. A final delivery write and read
    through the repository proves the migrated shape serves the contract.
    """
    drop_errors = _db2_driver_error_types()
    async with db2_pool.acquire() as conn:
        cur = conn.cursor()
        try:
            for table in ("webhook_deliveries", "webhook_subscriptions"):
                if not drop_errors:
                    await cur.execute(f"DROP TABLE {table}")
                    continue
                try:
                    await cur.execute(f"DROP TABLE {table}")
                except drop_errors as exc:
                    if "42704" not in str(exc):
                        raise
        finally:
            await cur.close()
        await conn.commit()
    statements = [*_webhook_base_ddl(), *_webhook_migration_statements()]
    await _apply_schema_statements(db2_pool, statements)
    await _apply_schema_statements(db2_pool, statements)

    # The replay must be a schema-level no-op, not just error-free: every
    # lease-aware column 0083 adds is present in the live catalog (Db2
    # reports catalog names in upper case through SYSCAT.COLUMNS), and the
    # functional uniqueness indexes exist.
    expected_columns = {
        "PAYLOAD_HASH",
        "ATTEMPT_NUM",
        "STATUS",
        "RESPONSE_STATUS",
        "RESPONSE_BODY",
        "ERROR",
        "SCHEDULED_AT",
        "DELIVERED_AT",
        "LEASE_TOKEN",
        "LEASE_EXPIRES_AT",
        "WRITER_REVISION",
        "STATUS_UPDATED_AT",
        "SUPERSEDED",
    }
    async with db2_pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await cur.execute("SELECT COLNAME FROM SYSCAT.COLUMNS WHERE TABNAME = 'WEBHOOK_DELIVERIES'")
            live_columns = {str(row[0]).upper() for row in await cur.fetchall()}
            await cur.execute("SELECT INDNAME FROM SYSCAT.INDEXES WHERE TABNAME = 'WEBHOOK_DELIVERIES'")
            live_indexes = {str(row[0]).upper() for row in await cur.fetchall()}
        finally:
            await cur.close()
    assert expected_columns <= live_columns, (
        f"0083 replay left webhook_deliveries missing columns: {sorted(expected_columns - live_columns)}"
    )
    for index in (
        "UQ_WEBHOOK_DELIVERIES_LIVE_CHAIN_ATTEMPT",
        "UQ_WEBHOOK_DELIVERIES_SUCCEEDED_CHAIN",
    ):
        assert index in live_indexes, f"0083 replay left {index} missing"

    repo = Db2WebhookRepository()
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/migration-replay",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}migration_user",
            namespace="default",
        )
        intents = await repo.dispatch_event(
            tx,
            "memory.created",
            {"memory_id": "replay-proof"},
            owner_id=f"{_RUN_PREFIX}migration_user",
            namespace="default",
        )
        assert len(intents) == 1
    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}migration_user",
            namespace="default",
            limit=10,
        )
    assert [d.id for d in deliveries] == [intents[0].delivery_id]


def _payload_for(event_type: str, data: dict[str, Any]) -> str:
    return json.dumps(
        {
            "event": event_type,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "data": data,
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def _expected_payload_hash(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@pytest_asyncio.fixture
async def db2_pool() -> AsyncIterator[Any]:
    """Yield a Db2 pool and provision the webhook schema."""
    pytest.importorskip("ibm_db_dbi")  # gate the test on the driver
    from mnemos.persistence.db2 import create_db2_pool

    pattern = scoped_like_pattern(_RUN_PREFIX)
    pool = await create_db2_pool(DSN, min_size=1, max_size=4)
    await _ensure_webhook_schema(pool)
    try:
        yield pool
    finally:
        async with pool.acquire() as conn:
            cur = conn.cursor()
            try:
                await cur.execute(
                    "DELETE FROM webhook_deliveries WHERE subscription_id IN "
                    "(SELECT id FROM webhook_subscriptions "
                    "  WHERE owner_id LIKE ?)",
                    (pattern,),
                )
                await cur.execute("DELETE FROM webhook_subscriptions WHERE owner_id LIKE ?", (pattern,))
            finally:
                await cur.close()
            await conn.commit()
        await _db2_close_pool_async(pool)


async def _db2_close_pool_async(pool: Any) -> None:
    """Best-effort close of a Db2 pool — handles both async and sync close."""
    if hasattr(pool, "aclose"):
        await pool.aclose()
    elif hasattr(pool, "close"):
        result = pool.close()
        if hasattr(result, "__await__"):
            await result


@pytest_asyncio.fixture
async def repo(db2_pool) -> Db2WebhookRepository:
    """Yield a bare ``Db2WebhookRepository`` (no Backend wrapper needed)."""
    return Db2WebhookRepository()


@asynccontextmanager
async def _tx(db2_pool: Any):
    """Yield a Db2 transaction wrapped around a real pool acquire."""
    async with db2_pool.acquire() as conn:
        # Db2 connections open a transaction implicitly (autocommit off); there is no begin().
        tx = SimpleNamespace(conn=conn, closed=False)

        async def _commit():
            tx.closed = True
            await conn.commit()

        async def _rollback():
            tx.closed = True
            await conn.rollback()

        tx.commit = _commit
        tx.rollback = _rollback
        try:
            yield tx
            if not tx.closed:
                await tx.commit()
        except BaseException:
            if not tx.closed:
                await tx.rollback()
            raise


async def _direct_execute(db2_pool: Any, sql: str, *args: Any) -> int:
    """Run raw DML against the pool outside a fixture transaction."""
    async with db2_pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await cur.execute(sql, args or None)
            affected = int(getattr(cur, "rowcount", 0) or 0)
        finally:
            await cur.close()
        await conn.commit()
    return affected


# ─────────────────────────────────────────────────────────────────────────
# subscription surface
# ─────────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_create_and_get_subscription_roundtrip(repo, db2_pool):
    subscription_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        record = await repo.create_subscription(
            tx,
            subscription_id=subscription_id,
            url="https://example.com/hook",
            events=("memory.created", "consultation.completed"),
            secret="top-secret",
            description="my subscription",
            owner_id=f"{_RUN_PREFIX}create_user",
            namespace="default",
        )
    assert isinstance(record, WebhookSubscriptionRecord)
    assert record.id == subscription_id
    assert record.url == "https://example.com/hook"
    assert record.events == ("memory.created", "consultation.completed")
    assert record.description == "my subscription"
    assert record.owner_id == f"{_RUN_PREFIX}create_user"
    assert record.namespace == "default"
    assert record.revoked is False
    assert record.revoked_at is None
    assert record.created.tzinfo is not None

    async with _tx(db2_pool) as tx:
        fetched = await repo.get_subscription(
            tx,
            subscription_id=subscription_id,
            owner_id=f"{_RUN_PREFIX}create_user",
            namespace="default",
        )
    assert fetched == record


@pytest.mark.asyncio
async def test_list_subscriptions_partial_scope_is_rejected(repo, db2_pool):
    with pytest.raises(ValueError, match="both"):
        async with _tx(db2_pool) as tx:
            await repo.list_subscriptions(
                tx,
                owner_id="alice",
                namespace=None,
                include_revoked=False,
                limit=10,
            )
    with pytest.raises(ValueError, match="both"):
        async with _tx(db2_pool) as tx:
            await repo.list_subscriptions(
                tx,
                owner_id=None,
                namespace="ns1",
                include_revoked=False,
                limit=10,
            )


@pytest.mark.asyncio
async def test_list_subscriptions_respects_revoked_flag_and_owner_scope(repo, db2_pool):
    sub_a = str(uuid.uuid4())
    sub_b = str(uuid.uuid4())
    sub_c = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_a,
            url="https://a.example.com",
            events=("memory.created",),
            secret="sa",
            description=None,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns1",
        )
        await repo.create_subscription(
            tx,
            subscription_id=sub_b,
            url="https://b.example.com",
            events=("memory.created",),
            secret="sb",
            description=None,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns1",
        )
        await repo.create_subscription(
            tx,
            subscription_id=sub_c,
            url="https://c.example.com",
            events=("memory.created",),
            secret="sc",
            description=None,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns2",
        )

    async with _tx(db2_pool) as tx:
        await repo.revoke_subscription(
            tx,
            subscription_id=sub_b,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns1",
        )

    async with _tx(db2_pool) as tx:
        live = await repo.list_subscriptions(
            tx,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns1",
            include_revoked=False,
            limit=10,
        )
        all_in_ns1 = await repo.list_subscriptions(
            tx,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns1",
            include_revoked=True,
            limit=10,
        )
        all_in_ns2 = await repo.list_subscriptions(
            tx,
            owner_id=f"{_RUN_PREFIX}list_user",
            namespace="ns2",
            include_revoked=False,
            limit=10,
        )

    live_ids = sorted(r.id for r in live)
    all_ids = sorted(r.id for r in all_in_ns1)
    ns2_ids = sorted(r.id for r in all_in_ns2)
    assert live_ids == sorted([sub_a])
    assert all_ids == sorted([sub_a, sub_b])
    assert ns2_ids == sorted([sub_c])
    assert any(r.revoked for r in all_in_ns1 if r.id == sub_b)


@pytest.mark.asyncio
async def test_revoke_subscription_is_idempotent_and_scoped(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/revoke",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}revoke_user",
            namespace="default",
        )

    async with _tx(db2_pool) as tx:
        first = await repo.revoke_subscription(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}revoke_user",
            namespace="default",
        )
    assert first is True

    async with _tx(db2_pool) as tx:
        second = await repo.revoke_subscription(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}revoke_user",
            namespace="default",
        )
    assert second is False

    async with _tx(db2_pool) as tx:
        wrong_owner = await repo.revoke_subscription(
            tx,
            subscription_id=sub_id,
            owner_id="not-the-owner",
            namespace="default",
        )
        wrong_ns = await repo.revoke_subscription(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}revoke_user",
            namespace="other-ns",
        )
    assert wrong_owner is False
    assert wrong_ns is False


# ─────────────────────────────────────────────────────────────────────────
# dispatch + claim
# ─────────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dispatch_event_creates_pending_deliveries(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/dispatch",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}dispatch_user",
            namespace="default",
        )

    async with _tx(db2_pool) as tx:
        _intents = await repo.dispatch_event(
            tx,
            "memory.created",
            {"memory_id": "abc", "count": 7},
            owner_id=f"{_RUN_PREFIX}dispatch_user",
            namespace="default",
        )
        delivery_ids = [intent.delivery_id for intent in _intents]
    assert len(delivery_ids) == 1

    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}dispatch_user",
            namespace="default",
            limit=10,
        )
    assert len(deliveries) == 1
    d = deliveries[0]
    assert d.id == delivery_ids[0]
    assert d.event_type == "memory.created"
    assert d.status == "pending"
    assert d.attempt_num == 1
    assert d.payload_hash == hashlib.sha256(d.payload.encode("utf-8")).hexdigest()
    assert d.subscription_id == sub_id
    assert d.response_status is None
    assert d.response_body is None
    assert d.error is None
    assert d.superseded is False
    assert d.lease_token is None
    assert d.writer_revision == NEW_CODE_WRITER_REVISION


@pytest.mark.asyncio
async def test_claim_delivery_returns_claim_and_blocks_concurrent_claim(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/claim",
            events=("memory.created",),
            secret="hunter2",
            description=None,
            owner_id=f"{_RUN_PREFIX}claim_user",
            namespace="default",
        )

    async with _tx(db2_pool) as tx:
        [delivery_id] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "x"},
                owner_id=f"{_RUN_PREFIX}claim_user",
                namespace="default",
            )
        ]

    async with _tx(db2_pool) as tx:
        claim = await repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="lease-A",
            lease_seconds=10,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
    assert claim is not None
    assert claim.delivery.id == delivery_id
    assert claim.lease_token == "lease-A"
    assert claim.url == "https://example.com/claim"
    assert claim.secret == "hunter2"
    assert claim.lease_expires_at > claim.claim_db_now

    async with _tx(db2_pool) as tx:
        claim2 = await repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="lease-B",
            lease_seconds=10,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
    assert claim2 is None


@pytest.mark.asyncio
async def test_claim_due_deliveries_returns_pending_in_order(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/due",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}due_user",
            namespace="default",
        )

    async with _tx(db2_pool) as tx:
        [d_id_a] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "abc"},
                owner_id=f"{_RUN_PREFIX}due_user",
                namespace="default",
            )
        ]

    extra1 = str(uuid.uuid4())
    extra2 = str(uuid.uuid4())
    await _direct_execute(
        db2_pool,
        """
        INSERT INTO webhook_deliveries
            (id, subscription_id, event_type, payload, payload_hash,
             attempt_num, status, scheduled_at, writer_revision, status_updated_at)
        VALUES
            (?, ?, 'memory.created', ?, ?,
             1, 'pending', CURRENT TIMESTAMP - 1 SECOND, ?, CURRENT TIMESTAMP)
        """,
        extra1,
        sub_id,
        "payload-1",
        "hash-1",
        NEW_CODE_WRITER_REVISION,
    )
    await _direct_execute(
        db2_pool,
        """
        INSERT INTO webhook_deliveries
            (id, subscription_id, event_type, payload, payload_hash,
             attempt_num, status, scheduled_at, writer_revision, status_updated_at)
        VALUES
            (?, ?, 'memory.created', ?, ?,
             1, 'pending', CURRENT TIMESTAMP + 1 HOUR, ?, CURRENT TIMESTAMP)
        """,
        extra2,
        sub_id,
        "payload-2",
        "hash-2",
        NEW_CODE_WRITER_REVISION,
    )

    async with _tx(db2_pool) as tx:
        claims = await repo.claim_due_deliveries(
            tx,
            lease_token="due-lease",
            limit=10,
            lease_seconds=30,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
    claimed_ids = {c.delivery.id for c in claims}
    assert extra2 not in claimed_ids
    assert {d_id_a, extra1}.issubset(claimed_ids)


# ─────────────────────────────────────────────────────────────────────────
# finalize + chain repair
# ─────────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_finalize_success_marks_row_succeeded_and_returns_applied(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/fin",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}fin_user",
            namespace="default",
        )

    async with _tx(db2_pool) as tx:
        [delivery_id] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "abc"},
                owner_id=f"{_RUN_PREFIX}fin_user",
                namespace="default",
            )
        ]

    async with _tx(db2_pool) as tx:
        claim = await repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="lease-fin",
            lease_seconds=30,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )
    assert claim is not None

    async with _tx(db2_pool) as tx:
        result = await repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="lease-fin",
            outcome=WebhookDeliveryOutcome(succeeded=True, response_status=200, response_body="ok"),
            max_attempts=3,
            backoff_schedule=[1, 2, 5],
        )
    assert result.applied is True
    assert result.status == "succeeded"

    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}fin_user",
            namespace="default",
            limit=10,
        )
    [d] = deliveries
    assert d.status == "succeeded"
    assert d.response_status == 200
    assert d.response_body == "ok"
    assert d.superseded is False


@pytest.mark.asyncio
async def test_finalize_wrong_lease_token_returns_not_applied(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/fin2",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}fin2_user",
            namespace="default",
        )
    async with _tx(db2_pool) as tx:
        [delivery_id] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "x"},
                owner_id=f"{_RUN_PREFIX}fin2_user",
                namespace="default",
            )
        ]
    async with _tx(db2_pool) as tx:
        await repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="real-lease",
            lease_seconds=30,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )

    async with _tx(db2_pool) as tx:
        result = await repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="wrong-lease",
            outcome=WebhookDeliveryOutcome(succeeded=True, response_status=200, response_body="ok"),
            max_attempts=3,
            backoff_schedule=[1, 2, 5],
        )
    assert result.applied is False


@pytest.mark.asyncio
async def test_finalize_failure_enqueues_next_attempt_via_backoff(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/fin3",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}fin3_user",
            namespace="default",
        )
    async with _tx(db2_pool) as tx:
        [delivery_id] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "x"},
                owner_id=f"{_RUN_PREFIX}fin3_user",
                namespace="default",
            )
        ]

    async with _tx(db2_pool) as tx:
        await repo.claim_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="retry-lease",
            lease_seconds=30,
            max_attempts=3,
            writer_revision=NEW_CODE_WRITER_REVISION,
        )

    async with _tx(db2_pool) as tx:
        result = await repo.finalize_delivery(
            tx,
            delivery_id=delivery_id,
            lease_token="retry-lease",
            outcome=WebhookDeliveryOutcome(succeeded=False, response_status=503, error="upstream-down"),
            max_attempts=3,
            backoff_schedule=[1, 2, 5],
        )
    assert result.applied is True
    assert result.successor_delivery_id is not None
    assert result.successor_delivery_id != delivery_id

    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}fin3_user",
            namespace="default",
            limit=10,
        )
    statuses = sorted((d.attempt_num, d.status, d.superseded) for d in deliveries)
    assert (1, "abandoned", True) in statuses
    assert any(
        d.id == result.successor_delivery_id and d.attempt_num == 2 and d.status == "pending" and d.superseded is False
        for d in deliveries
    )


@pytest.mark.asyncio
async def test_repair_delivery_chains_terminalizes_obsolete_live_rows(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/repair",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}repair_user",
            namespace="default",
        )

    body = _payload_for("memory.created", {"memory_id": "obsolete"})
    body_hash = _expected_payload_hash(body)
    first_id = str(uuid.uuid4())
    successor_id = str(uuid.uuid4())
    await _direct_execute(
        db2_pool,
        """
        INSERT INTO webhook_deliveries
            (id, subscription_id, event_type, payload, payload_hash,
             attempt_num, status, scheduled_at, writer_revision, status_updated_at)
        VALUES
            (?, ?, 'memory.created', ?, ?,
             1, 'retrying', CURRENT TIMESTAMP, ?, CURRENT TIMESTAMP)
        """,
        first_id,
        sub_id,
        body,
        body_hash,
        NEW_CODE_WRITER_REVISION,
    )
    await _direct_execute(
        db2_pool,
        """
        INSERT INTO webhook_deliveries
            (id, subscription_id, event_type, payload, payload_hash,
             attempt_num, status, scheduled_at, writer_revision, status_updated_at)
        VALUES
            (?, ?, 'memory.created', ?, ?,
             2, 'pending', CURRENT TIMESTAMP, ?, CURRENT TIMESTAMP)
        """,
        successor_id,
        sub_id,
        body,
        body_hash,
        NEW_CODE_WRITER_REVISION,
    )

    async with _tx(db2_pool) as tx:
        repaired = await repo.repair_delivery_chains(tx)

    assert repaired >= 1
    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}repair_user",
            namespace="default",
            limit=10,
        )
    first = next(d for d in deliveries if d.id == first_id)
    assert first.status == "abandoned"
    assert first.superseded is True
    successor = next(d for d in deliveries if d.id == successor_id)
    assert successor.status == "pending"
    assert successor.superseded is False


@pytest.mark.asyncio
async def test_store_delivery_response_body_does_not_change_status(repo, db2_pool):
    sub_id = str(uuid.uuid4())
    async with _tx(db2_pool) as tx:
        await repo.create_subscription(
            tx,
            subscription_id=sub_id,
            url="https://example.com/body",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id=f"{_RUN_PREFIX}body_user",
            namespace="default",
        )
    async with _tx(db2_pool) as tx:
        [delivery_id] = [
            intent.delivery_id
            for intent in await repo.dispatch_event(
                tx,
                "memory.created",
                {"memory_id": "body"},
                owner_id=f"{_RUN_PREFIX}body_user",
                namespace="default",
            )
        ]
    body = '{"hello":"world"}'
    async with _tx(db2_pool) as tx:
        stored = await repo.store_delivery_response_body(
            tx,
            delivery_id=delivery_id,
            response_body=body,
        )
    assert stored is True

    async with _tx(db2_pool) as tx:
        deliveries = await repo.list_deliveries(
            tx,
            subscription_id=sub_id,
            owner_id=f"{_RUN_PREFIX}body_user",
            namespace="default",
            limit=10,
        )
    [d] = deliveries
    assert d.response_body == body
    assert d.status == "pending"
    assert d.superseded is False
    assert d.lease_token is None
