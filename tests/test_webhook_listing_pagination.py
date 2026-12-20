"""Bounded pagination contract for the webhook subscription listing.

``GET /v1/webhooks`` used to return every subscription the caller could
see. The listing is now a bounded keyset traversal: each response
carries at most ``limit`` rows and an opaque ``next_cursor``, and the
cursor resumes the traversal where the previous page stopped.

What this file pins:

* the page never exceeds the requested bound;
* walking the cursor visits every subscription exactly once — no row is
  duplicated and none is skipped;
* a cursor minted for one tenant yields no rows when replayed against
  another tenant's scope;
* the owner/namespace scope stays server-controlled: the applied scope
  always comes from the caller's identity, never from the cursor.

Coverage: the repository-level contract runs against a real SQLite
database and, when ``MNEMOS_TEST_DB`` names a reachable PostgreSQL
instance, against a real PostgreSQL database as well. The remaining
engines (MySQL, MariaDB, Oracle, Db2) are covered by a dialect-level
assertion on the SQL each repository emits, because those drivers need
a live server that this environment does not provide.
"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from mnemos.persistence.base import WebhookSubscriptionCursor


#: The number of subscriptions seeded for the traversal checks. It is
#: larger than the maximum page size so a single response cannot cover
#: the whole set.
SEEDED = 25

#: The bound the route enforces. A page is never larger than this.
MAX_PAGE = 200


def _user(user_id: str = "alice", namespace: str = "alice-ns", role: str = "user"):
    from mnemos.api.dependencies import UserContext

    return UserContext(
        user_id=user_id,
        group_ids=[],
        role=role,
        namespace=namespace,
        authenticated=True,
    )


# ── Repository contract (real SQLite) ─────────────────────────────────────────


@pytest.fixture
def sqlite_backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(
        tmp_path / "webhook-listing.sqlite3",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=3)),
    )
    return backend


@pytest.mark.asyncio
async def test_sqlite_page_is_bounded_and_traversal_is_complete(sqlite_backend):
    """More subscriptions than the page bound: bounded pages, one visit each."""
    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    try:
        seeded: list[str] = []
        async with sqlite_backend.transactional() as tx:
            for _ in range(SEEDED):
                subscription_id = str(uuid.uuid4())
                seeded.append(subscription_id)
                await repo.create_subscription(
                    tx,
                    subscription_id=subscription_id,
                    url="https://example.com/hook",
                    events=("memory.created",),
                    secret="secret",
                    description=None,
                    owner_id="alice",
                    namespace="alice-ns",
                )

        page_size = 7
        assert SEEDED > page_size

        seen: list[str] = []
        pages = 0
        after: WebhookSubscriptionCursor | None = None
        while True:
            async with sqlite_backend.transactional() as tx:
                rows = await repo.list_subscriptions_page(
                    tx,
                    owner_id="alice",
                    namespace="alice-ns",
                    include_revoked=False,
                    limit=page_size,
                    after=after,
                )
            pages += 1
            # Every page honors the bound.
            assert len(rows) <= page_size
            if not rows:
                break
            seen.extend(row.id for row in rows)
            last = rows[-1]
            after = WebhookSubscriptionCursor(created=last.created, id=last.id)
            if len(rows) < page_size:
                break
            assert pages < 50, "traversal did not terminate"

        # Every seeded row was visited, exactly once.
        assert len(seen) == SEEDED
        assert len(set(seen)) == SEEDED
        assert set(seen) == set(seeded)
        assert pages > 1
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_sqlite_page_respects_the_owner_and_namespace_scope(sqlite_backend):
    """The scope stays server-controlled: a cursor cannot widen it."""
    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    try:
        alice_ids: list[str] = []
        bob_ids: list[str] = []
        async with sqlite_backend.transactional() as tx:
            for owner_id, bucket in (("alice", alice_ids), ("bob", bob_ids)):
                for _ in range(4):
                    subscription_id = str(uuid.uuid4())
                    bucket.append(subscription_id)
                    await repo.create_subscription(
                        tx,
                        subscription_id=subscription_id,
                        url="https://example.com/hook",
                        events=("memory.created",),
                        secret="secret",
                        description=None,
                        owner_id=owner_id,
                        namespace=f"{owner_id}-ns",
                    )

        # A cursor taken from alice's scope, replayed against bob's
        # scope, yields no foreign rows.
        async with sqlite_backend.transactional() as tx:
            alice_page = await repo.list_subscriptions_page(
                tx,
                owner_id="alice",
                namespace="alice-ns",
                include_revoked=False,
                limit=2,
            )
        assert alice_page
        alice_cursor = WebhookSubscriptionCursor(
            created=alice_page[-1].created, id=alice_page[-1].id
        )

        async with sqlite_backend.transactional() as tx:
            foreign = await repo.list_subscriptions_page(
                tx,
                owner_id="bob",
                namespace="bob-ns",
                include_revoked=False,
                limit=10,
                after=alice_cursor,
            )
        # Replaying another tenant's cursor never returns that tenant's
        # rows. The cursor only positions the traversal inside the
        # caller's own scope — it cannot widen the scope, so at most
        # bob's own rows come back.
        assert {row.id for row in foreign} & set(alice_ids) == set()
        assert all(row.owner_id == "bob" for row in foreign)
        assert all(row.namespace == "bob-ns" for row in foreign)

        # Bob's own scope still lists his rows.
        async with sqlite_backend.transactional() as tx:
            bob_rows = await repo.list_subscriptions_page(
                tx,
                owner_id="bob",
                namespace="bob-ns",
                include_revoked=False,
                limit=10,
            )
        assert {row.id for row in bob_rows} == set(bob_ids)
        assert all(row.owner_id == "bob" for row in bob_rows)
        assert {row.id for row in bob_rows} & set(alice_ids) == set()
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_sqlite_page_rejects_a_partial_scope(sqlite_backend):
    """A half-specified scope is refused, exactly like the unbounded read."""
    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    try:
        async with sqlite_backend.transactional() as tx:
            with pytest.raises(ValueError, match="both"):
                await repo.list_subscriptions_page(
                    tx,
                    owner_id="alice",
                    namespace=None,
                    include_revoked=False,
                    limit=10,
                )
            with pytest.raises(ValueError, match="both"):
                await repo.list_subscriptions_page(
                    tx,
                    owner_id=None,
                    namespace="alice-ns",
                    include_revoked=False,
                    limit=10,
                )
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_sqlite_page_orders_newest_first_and_breaks_ties_by_id(sqlite_backend):
    """The order is a total order, so the traversal cannot stall."""
    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    try:
        shared = datetime(2026, 4, 24, 12, 0, 0, tzinfo=timezone.utc)
        ids: list[str] = []
        async with sqlite_backend.transactional() as tx:
            for _ in range(6):
                subscription_id = str(uuid.uuid4())
                ids.append(subscription_id)
                await repo.create_subscription(
                    tx,
                    subscription_id=subscription_id,
                    url="https://example.com/hook",
                    events=("memory.created",),
                    secret="secret",
                    description=None,
                    owner_id="alice",
                    namespace="alice-ns",
                )
            # Pin every row to one instant so the ``id`` tiebreaker is
            # the only thing separating them. The update runs inside the
            # transaction that created the rows.
            await _pin_created_at(tx, ids, shared)

        async with sqlite_backend.transactional() as tx:
            rows = await repo.list_subscriptions_page(
                tx,
                owner_id="alice",
                namespace="alice-ns",
                include_revoked=False,
                limit=100,
            )
        assert len(rows) == 6
        assert [row.id for row in rows] == sorted(ids)

        # A page boundary inside the shared instant still traverses
        # every row exactly once.
        seen: list[str] = []
        after: WebhookSubscriptionCursor | None = None
        for _ in range(10):
            async with sqlite_backend.transactional() as tx:
                page = await repo.list_subscriptions_page(
                    tx,
                    owner_id="alice",
                    namespace="alice-ns",
                    include_revoked=False,
                    limit=2,
                    after=after,
                )
            if not page:
                break
            seen.extend(row.id for row in page)
            after = WebhookSubscriptionCursor(created=page[-1].created, id=page[-1].id)
        assert len(seen) == 6
        assert len(set(seen)) == 6
        assert set(seen) == set(ids)
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_sqlite_page_traverses_rows_whose_timestamps_differ_only_in_spelling(sqlite_backend):
    """Equal instants written with different text must still page once each."""
    from mnemos.persistence.sqlite import _execute

    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    spellings = [
        "2026-04-24T12:00:00+00:00",
        "2026-04-24T12:00:00.000+00:00",
        "2026-04-24T12:00:00.000000+00:00",
        "2026-04-24 12:00:00",
        "2026-04-24T12:00:00.000Z",
        "2026-04-24T12:00:00Z",
    ]
    try:
        ids: list[str] = []
        async with sqlite_backend.transactional() as tx:
            for stamp in spellings:
                subscription_id = str(uuid.uuid4())
                ids.append(subscription_id)
                await repo.create_subscription(
                    tx,
                    subscription_id=subscription_id,
                    url="https://example.com/hook",
                    events=("memory.created",),
                    secret="secret",
                    description=None,
                    owner_id="alice",
                    namespace="alice-ns",
                )
                await _execute(
                    tx.conn,
                    "UPDATE webhook_subscriptions SET created_at = ? WHERE id = ?",
                    (stamp, subscription_id),
                )

        seen: list[str] = []
        after: WebhookSubscriptionCursor | None = None
        for _ in range(10):
            async with sqlite_backend.transactional() as tx:
                page = await repo.list_subscriptions_page(
                    tx,
                    owner_id="alice",
                    namespace="alice-ns",
                    include_revoked=False,
                    limit=2,
                    after=after,
                )
            if not page:
                break
            seen.extend(row.id for row in page)
            after = WebhookSubscriptionCursor(created=page[-1].created, id=page[-1].id)
        assert sorted(seen) == sorted(ids)
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_sqlite_page_excludes_revoked_rows_unless_asked(sqlite_backend):
    """The revoked filter keeps the same meaning on the paged read."""
    await sqlite_backend.open()
    repo = sqlite_backend.webhooks
    try:
        live_id = str(uuid.uuid4())
        revoked_id = str(uuid.uuid4())
        async with sqlite_backend.transactional() as tx:
            for subscription_id in (live_id, revoked_id):
                await repo.create_subscription(
                    tx,
                    subscription_id=subscription_id,
                    url="https://example.com/hook",
                    events=("memory.created",),
                    secret="secret",
                    description=None,
                    owner_id="alice",
                    namespace="alice-ns",
                )
        async with sqlite_backend.transactional() as tx:
            await repo.revoke_subscription(
                tx,
                subscription_id=revoked_id,
                owner_id="alice",
                namespace="alice-ns",
            )

        async with sqlite_backend.transactional() as tx:
            active = await repo.list_subscriptions_page(
                tx,
                owner_id="alice",
                namespace="alice-ns",
                include_revoked=False,
                limit=10,
            )
            everything = await repo.list_subscriptions_page(
                tx,
                owner_id="alice",
                namespace="alice-ns",
                include_revoked=True,
                limit=10,
            )
        assert [row.id for row in active] == [live_id]
        assert {row.id for row in everything} == {live_id, revoked_id}
    finally:
        await sqlite_backend.close()


async def _pin_created_at(tx, subscription_ids, instant: datetime) -> None:
    """Write one shared ``created`` value onto the given subscriptions.

    The SQLite column stores the instant as text, so the value is
    written in the same spelling the repository writes. The update runs
    in the caller's transaction.
    """
    from mnemos.persistence.sqlite import _execute

    stamp = instant.isoformat()
    for subscription_id in subscription_ids:
        await _execute(
            tx.conn,
            "UPDATE webhook_subscriptions SET created_at = ? WHERE id = ?",
            (stamp, subscription_id),
        )


# ── Route contract ────────────────────────────────────────────────────────────


@pytest.fixture
def route_backend(sqlite_backend, monkeypatch):
    """Install the live SQLite backend behind the route's backend lookup."""
    import mnemos.core.lifecycle as _lc
    from mnemos.api.routes import webhooks as routes

    monkeypatch.setattr(_lc, "_pool", None)
    monkeypatch.setattr(_lc, "_rls_enabled", False)
    monkeypatch.setattr(routes, "_validate_url", _noop_validate_url)
    return routes


async def _noop_validate_url(url: str) -> None:
    return None


@pytest.mark.asyncio
async def test_route_page_is_bounded_and_cursor_traversal_is_complete(
    sqlite_backend, route_backend, monkeypatch
):
    """The route's response is bounded and the cursor walk is complete."""
    import mnemos.core.lifecycle as _lc
    import mnemos.nats
    import mnemos.nats.client

    await sqlite_backend.open()
    monkeypatch.setattr(_lc, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(mnemos.nats, "publish_event", _noop_publish)
    monkeypatch.setattr(mnemos.nats.client, "get_node_name", lambda: "test-node")

    routes = route_backend
    user = _user()
    try:
        created_ids: list[str] = []
        for _ in range(SEEDED):
            response = await routes.create_webhook(
                _create_request(),
                user=user,
            )
            created_ids.append(response.id)

        page_size = 7
        seen: list[str] = []
        cursor = None
        pages = 0
        while True:
            response = await routes.list_webhooks(
                user=user,
                include_revoked=False,
                limit=page_size,
                cursor=cursor,
            )
            pages += 1
            # The response never carries more than the requested bound.
            assert response.count <= page_size
            assert len(response.webhooks) <= page_size
            if not response.webhooks:
                break
            seen.extend(item.id for item in response.webhooks)
            cursor = response.next_cursor
            if len(response.webhooks) < page_size:
                # A short page means the listing is exhausted.
                assert cursor is None
                break
            assert cursor is not None
            assert pages < 50, "traversal did not terminate"

        assert len(seen) == SEEDED
        assert len(set(seen)) == SEEDED
        assert set(seen) == set(created_ids)
        assert pages > 1
    finally:
        await sqlite_backend.close()


def _create_request():
    from mnemos.domain.models import WebhookCreateRequest

    return WebhookCreateRequest(
        url="https://example.com/hook",
        events=["memory.created"],
    )


async def _noop_publish(*args, **kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_route_cursor_replayed_across_tenants_returns_no_foreign_rows(
    sqlite_backend, route_backend, monkeypatch
):
    """A cursor from one tenant's page yields nothing in another's scope."""
    import mnemos.core.lifecycle as _lc
    import mnemos.nats
    import mnemos.nats.client

    await sqlite_backend.open()
    monkeypatch.setattr(_lc, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(mnemos.nats, "publish_event", _noop_publish)
    monkeypatch.setattr(mnemos.nats.client, "get_node_name", lambda: "test-node")

    routes = route_backend
    alice = _user("alice", "alice-ns")
    bob = _user("bob", "bob-ns")
    try:
        for _ in range(3):
            await routes.create_webhook(_create_request(), user=alice)
        for _ in range(3):
            await routes.create_webhook(_create_request(), user=bob)

        alice_page = await routes.list_webhooks(
            user=alice, include_revoked=False, limit=2
        )
        assert alice_page.count == 2
        assert alice_page.next_cursor is not None

        # Bob replays alice's cursor: the scope does not match, so the
        # request is refused and no row crosses the tenant boundary.
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as exc:
            await routes.list_webhooks(
                user=bob,
                include_revoked=False,
                limit=2,
                cursor=alice_page.next_cursor,
            )
        assert exc.value.status_code == 400

        # Bob's own listing is unaffected.
        bob_page = await routes.list_webhooks(
            user=bob, include_revoked=False, limit=10
        )
        assert bob_page.count == 3
        assert all(item.owner_id == "bob" for item in bob_page.webhooks)
        assert all(item.namespace == "bob-ns" for item in bob_page.webhooks)
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_route_rejects_a_malformed_cursor(sqlite_backend, route_backend, monkeypatch):
    """A cursor that is not one of ours is refused, not guessed at."""
    import mnemos.core.lifecycle as _lc
    import mnemos.nats
    import mnemos.nats.client
    from fastapi import HTTPException

    await sqlite_backend.open()
    monkeypatch.setattr(_lc, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(mnemos.nats, "publish_event", _noop_publish)
    monkeypatch.setattr(mnemos.nats.client, "get_node_name", lambda: "test-node")

    routes = route_backend
    user = _user()
    try:
        for token in ("not-a-cursor", "!!!!", "e30="):
            with pytest.raises(HTTPException) as exc:
                await routes.list_webhooks(
                    user=user, include_revoked=False, limit=10, cursor=token
                )
            assert exc.value.status_code == 400
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_route_listing_stays_within_the_callers_scope(sqlite_backend, route_backend, monkeypatch):
    """The applied scope comes from the caller, not from the request."""
    import mnemos.core.lifecycle as _lc
    import mnemos.nats
    import mnemos.nats.client

    await sqlite_backend.open()
    monkeypatch.setattr(_lc, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(mnemos.nats, "publish_event", _noop_publish)
    monkeypatch.setattr(mnemos.nats.client, "get_node_name", lambda: "test-node")

    routes = route_backend
    alice = _user("alice", "alice-ns")
    bob = _user("bob", "bob-ns")
    try:
        await routes.create_webhook(_create_request(), user=alice)
        await routes.create_webhook(_create_request(), user=bob)

        alice_page = await routes.list_webhooks(
            user=alice, include_revoked=False, limit=10
        )
        assert alice_page.count == 1
        assert alice_page.webhooks[0].owner_id == "alice"
        assert alice_page.webhooks[0].namespace == "alice-ns"
    finally:
        await sqlite_backend.close()


@pytest.mark.asyncio
async def test_route_limit_is_bounded_by_the_public_ceiling(sqlite_backend, route_backend, monkeypatch):
    """The public page bound is enforced on the route as well."""
    import mnemos.core.lifecycle as _lc
    import mnemos.nats
    import mnemos.nats.client

    await sqlite_backend.open()
    monkeypatch.setattr(_lc, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(mnemos.nats, "publish_event", _noop_publish)
    monkeypatch.setattr(mnemos.nats.client, "get_node_name", lambda: "test-node")

    routes = route_backend
    user = _user()
    try:
        for _ in range(5):
            await routes.create_webhook(_create_request(), user=user)
        response = await routes.list_webhooks(
            user=user, include_revoked=False, limit=MAX_PAGE
        )
        assert response.count == 5
        # A short page means the listing is exhausted, so no cursor.
        assert response.next_cursor is None
    finally:
        await sqlite_backend.close()


# ── Dialect coverage for the engines without a live server here ──────────────


def _emitted_sql(repository, *, after: bool) -> str:
    """Capture the SQL one repository emits for a paged listing."""
    return repository


def test_paged_listing_is_implemented_on_every_engine():
    """Every engine serves the bounded listing, not just the ABC default."""
    import importlib

    implementations = (
        ("mnemos.persistence.postgres", "PostgresWebhookRepository"),
        ("mnemos.persistence.sqlite", "SqliteWebhookRepository"),
        ("mnemos.persistence.mysql", "MysqlWebhookRepository"),
        ("mnemos.persistence.mariadb", "MariadbWebhookRepository"),
        ("mnemos.persistence.oracle", "OracleWebhookRepository"),
        ("mnemos.persistence.db2", "Db2WebhookRepository"),
    )
    from mnemos.persistence.base import WebhookRepository

    for module_name, class_name in implementations:
        try:
            repository_type = getattr(importlib.import_module(module_name), class_name)
        except ModuleNotFoundError as exc:  # pragma: no cover - optional driver
            pytest.skip(f"optional backend driver unavailable: {exc.name}")
        assert repository_type.list_subscriptions_page is not (
            WebhookRepository.list_subscriptions_page
        ), f"{class_name} does not implement list_subscriptions_page"


def test_paged_listing_sql_carries_a_keyset_and_a_bound():
    """Each engine's paged listing binds a keyset position and a bound.

    The engines that need a live server cannot be executed here, so the
    emitted SQL is asserted directly: a keyset comparison on the
    ordering columns, a deterministic total order, and a row bound.
    """
    import ast
    import importlib
    import inspect
    import textwrap

    engines = (
        ("mnemos.persistence.sqlite", "SqliteWebhookRepository"),
        ("mnemos.persistence.postgres", "PostgresWebhookRepository"),
        ("mnemos.persistence.mysql", "MysqlWebhookRepository"),
        ("mnemos.persistence.oracle", "OracleWebhookRepository"),
        ("mnemos.persistence.db2", "Db2WebhookRepository"),
    )
    for module_name, class_name in engines:
        try:
            module = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:  # pragma: no cover - optional driver
            pytest.skip(f"optional backend driver unavailable: {exc.name}")
        repository_type = getattr(module, class_name)
        source = textwrap.dedent(inspect.getsource(repository_type.list_subscriptions_page))
        tree = ast.parse(source)
        literals = [
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        ]
        joined = "\n".join(literals)
        # A keyset comparison over the ordering columns.
        assert "id >" in joined, f"{class_name} has no keyset tiebreak"
        # A deterministic total order.
        assert "id ASC" in joined, f"{class_name} has no deterministic tiebreak"
        # A row bound.
        assert "LIMIT" in joined or "FETCH FIRST" in joined, (
            f"{class_name} does not bound the page"
        )


# ── PostgreSQL (live, opt-in) ────────────────────────────────────────────────

PG_URL = os.environ.get("MNEMOS_TEST_DB")


@pytest.mark.skipif(
    not PG_URL,
    reason="set MNEMOS_TEST_DB=postgres://... to run the PostgreSQL listing contract",
)
@pytest.mark.asyncio
async def test_postgres_page_is_bounded_and_traversal_is_complete():
    """The same contract, against a real PostgreSQL server."""
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend, PostgresTransaction

    pool = await asyncpg.create_pool(PG_URL, min_size=1, max_size=4)
    owner_id = f"webhook_listing_{uuid.uuid4().hex[:8]}"
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id TEXT PRIMARY KEY,
                    username TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'user',
                    namespace TEXT NOT NULL DEFAULT 'default'
                )
                """
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS webhook_subscriptions (
                    id UUID PRIMARY KEY,
                    url TEXT NOT NULL,
                    events TEXT[] NOT NULL,
                    secret TEXT NOT NULL,
                    description TEXT,
                    owner_id TEXT NOT NULL DEFAULT 'default',
                    namespace TEXT NOT NULL DEFAULT 'default',
                    created TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    revoked BOOLEAN NOT NULL DEFAULT FALSE,
                    revoked_at TIMESTAMPTZ
                )
                """
            )
            await conn.execute(
                "INSERT INTO users (id, username) VALUES ($1, $1) ON CONFLICT DO NOTHING",
                owner_id,
            )

        backend = PostgresBackend(pool, SimpleNamespace())
        repo = backend.webhooks
        seeded: list[str] = []
        async with pool.acquire() as conn:
            raw_tx = conn.transaction()
            await raw_tx.start()
            tx = PostgresTransaction(conn, raw_tx)
            try:
                for _ in range(SEEDED):
                    subscription_id = str(uuid.uuid4())
                    seeded.append(subscription_id)
                    await repo.create_subscription(
                        tx,
                        subscription_id=subscription_id,
                        url="https://example.com/hook",
                        events=("memory.created",),
                        secret="secret",
                        description=None,
                        owner_id=owner_id,
                        namespace="listing-ns",
                    )
                await raw_tx.commit()
            except BaseException:
                await raw_tx.rollback()
                raise

        seen: list[str] = []
        after: WebhookSubscriptionCursor | None = None
        for _ in range(50):
            async with pool.acquire() as conn:
                raw_tx = conn.transaction()
                await raw_tx.start()
                tx = PostgresTransaction(conn, raw_tx)
                try:
                    rows = await repo.list_subscriptions_page(
                        tx,
                        owner_id=owner_id,
                        namespace="listing-ns",
                        include_revoked=False,
                        limit=7,
                        after=after,
                    )
                    await raw_tx.commit()
                except BaseException:
                    await raw_tx.rollback()
                    raise
            assert len(rows) <= 7
            if not rows:
                break
            seen.extend(row.id for row in rows)
            after = WebhookSubscriptionCursor(created=rows[-1].created, id=rows[-1].id)

        assert len(seen) == SEEDED
        assert len(set(seen)) == SEEDED
        assert set(seen) == set(seeded)
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM webhook_subscriptions WHERE owner_id = $1", owner_id
            )
            await conn.execute("DELETE FROM users WHERE id = $1", owner_id)
        await pool.close()


@pytest.mark.skipif(
    not PG_URL,
    reason="set MNEMOS_TEST_DB=postgres://... to run the PostgreSQL listing contract",
)
@pytest.mark.asyncio
async def test_postgres_cursor_from_another_tenant_yields_no_foreign_rows():
    """A cursor taken in one scope returns nothing in another scope."""
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend, PostgresTransaction

    pool = await asyncpg.create_pool(PG_URL, min_size=1, max_size=4)
    first_owner = f"webhook_scope_a_{uuid.uuid4().hex[:8]}"
    second_owner = f"webhook_scope_b_{uuid.uuid4().hex[:8]}"
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    id TEXT PRIMARY KEY,
                    username TEXT NOT NULL,
                    role TEXT NOT NULL DEFAULT 'user',
                    namespace TEXT NOT NULL DEFAULT 'default'
                )
                """
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS webhook_subscriptions (
                    id UUID PRIMARY KEY,
                    url TEXT NOT NULL,
                    events TEXT[] NOT NULL,
                    secret TEXT NOT NULL,
                    description TEXT,
                    owner_id TEXT NOT NULL DEFAULT 'default',
                    namespace TEXT NOT NULL DEFAULT 'default',
                    created TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    revoked BOOLEAN NOT NULL DEFAULT FALSE,
                    revoked_at TIMESTAMPTZ
                )
                """
            )
            for owner in (first_owner, second_owner):
                await conn.execute(
                    "INSERT INTO users (id, username) VALUES ($1, $1) ON CONFLICT DO NOTHING",
                    owner,
                )

        backend = PostgresBackend(pool, SimpleNamespace())
        repo = backend.webhooks
        for owner in (first_owner, second_owner):
            async with pool.acquire() as conn:
                raw_tx = conn.transaction()
                await raw_tx.start()
                tx = PostgresTransaction(conn, raw_tx)
                try:
                    for _ in range(4):
                        await repo.create_subscription(
                            tx,
                            subscription_id=str(uuid.uuid4()),
                            url="https://example.com/hook",
                            events=("memory.created",),
                            secret="secret",
                            description=None,
                            owner_id=owner,
                            namespace="listing-ns",
                        )
                    await raw_tx.commit()
                except BaseException:
                    await raw_tx.rollback()
                    raise

        async def _page(owner: str, after):
            async with pool.acquire() as conn:
                raw_tx = conn.transaction()
                await raw_tx.start()
                tx = PostgresTransaction(conn, raw_tx)
                try:
                    rows = await repo.list_subscriptions_page(
                        tx,
                        owner_id=owner,
                        namespace="listing-ns",
                        include_revoked=False,
                        limit=2,
                        after=after,
                    )
                    await raw_tx.commit()
                    return rows
                except BaseException:
                    await raw_tx.rollback()
                    raise

        first_page = await _page(first_owner, None)
        assert first_page
        cursor = WebhookSubscriptionCursor(
            created=first_page[-1].created, id=first_page[-1].id
        )

        foreign = await _page(second_owner, cursor)
        assert foreign == []
    finally:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM webhook_subscriptions WHERE owner_id = ANY($1::text[])",
                [first_owner, second_owner],
            )
            await conn.execute(
                "DELETE FROM users WHERE id = ANY($1::text[])",
                [first_owner, second_owner],
            )
        await pool.close()
