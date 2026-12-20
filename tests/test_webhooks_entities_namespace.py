"""Webhooks + entities Tier 3 namespace enforcement (v3.2).

After per-user namespaces landed in 2aa41ea, webhooks + entities
were the last handlers still scoping by owner_id only. Codex audit
019dbd11 flagged this as "latent design drift rather than an
immediate exploit" under the old single-namespace auth. With
multi-namespace auth live, it becomes real. These tests pin the
two-dim gate:

  * webhooks: create with cross-namespace request → 403 for non-root.
    list / get / revoke / deliveries all filter by owner_id AND
    namespace for non-root; root bypasses both.
  * entities: INSERT stamps namespace from caller; list / get /
    patch paths filter owner_id AND namespace. Root-only overrides
    via ?owner_id= + ?namespace= query params.
"""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.persistence.base import WebhookSubscriptionRecord


def _alice(ns: str = "alice-ns") -> UserContext:
    return UserContext(
        user_id="alice", group_ids=[], role="user",
        namespace=ns, authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin", group_ids=[], role="root",
        namespace="default", authenticated=True,
    )


class _Conn:
    def __init__(self, *, rows=None, row=None):
        self._rows = rows or []
        self._row = row
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.fetchrow_calls: list[tuple[str, tuple]] = []
        self.execute_calls: list[tuple[str, tuple]] = []

    async def fetch(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        return self._rows

    async def fetchrow(self, sql: str, *args):
        self.fetchrow_calls.append((sql, args))
        return self._row

    async def execute(self, sql: str, *args):
        self.execute_calls.append((sql, args))
        return "OK"


class _PostgresTransaction:
    """CROSS-T33: transaction-shaped stand-in the lifecycle dialect
    resolver accepts. The resolver keys off the type NAME, so this class
    is literally named ``PostgresTransaction``; ``conn`` gives the fence
    probe (and routes reading the pool directly) the recording conn."""

    def __init__(self, conn: _Conn) -> None:
        self._conn = conn

    @property
    def conn(self) -> _Conn:
        return self._conn

    async def fetch(self, sql: str, *args):
        return await self._conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args):
        return await self._conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args):
        return await self._conn.fetchval(sql, *args)

    async def execute(self, sql: str, *args):
        return await self._conn.execute(sql, *args)


class _PoolCtx:
    def __init__(self, conn): self.conn = conn
    async def __aenter__(self): return self.conn
    async def __aexit__(self, *a): return False


def _install(monkeypatch, conn):
    import mnemos.core.lifecycle as lc
    pool = MagicMock()
    # The fenced entity create route probes the deletion fence inside its
    # write transaction; hand routes a transaction-shaped stand-in the
    # lifecycle dialect resolver accepts (``PostgresTransaction`` exposes
    # ``conn`` and forwards the recording surface).
    pool.acquire = lambda: _PoolCtx(_PostgresTransaction(conn))
    monkeypatch.setattr(lc, "_pool", pool)
    # The entity routes gate on a PostgresBackend instance and resolve the
    # backend through ``backend_or_503``; install the shared pool-backed
    # fake (a PostgresBackend subclass) so those gates pass. The fake
    # leaves the deletion-fence repository UNWIRED (its inherited property
    # raises), which the domain resolver treats as "not wired".
    from tests._fake_backend import FakePoolBackedBackend

    monkeypatch.setattr(lc, "_persistence_backend", FakePoolBackedBackend(None))


class _UnwiredBackend:
    """Pool-less facade: no deletion-fence repository wired.

    The domain fence resolver treats ``NotImplementedError`` from the
    ``deletion_fence`` property as "not wired" and falls back to the worker
    probe — which the fenced-create test patches to "no active request".
    The read-only tests in this file never reach the probe at all.
    """

    supports_webhooks = False

    @property
    def deletion_fence(self):
        raise NotImplementedError("deletion fence repository is not implemented")


def _install_unwired_backend(monkeypatch):
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", _UnwiredBackend())


class _WebhookRepo:
    def __init__(self):
        self.subscriptions: list[WebhookSubscriptionRecord] = []
        self.calls: list[tuple[str, dict]] = []

    async def create_subscription(self, _tx, **kwargs):
        self.calls.append(("create_subscription", kwargs))
        row = WebhookSubscriptionRecord(
            id=kwargs["subscription_id"],
            url=kwargs["url"],
            events=tuple(kwargs["events"]),
            description=kwargs["description"],
            owner_id=kwargs["owner_id"],
            namespace=kwargs["namespace"],
            created=datetime.now(timezone.utc),
            revoked=False,
            revoked_at=None,
        )
        self.subscriptions.append(row)
        return row

    async def list_subscriptions(self, _tx, **kwargs):
        self.calls.append(("list_subscriptions", kwargs))
        rows = self.subscriptions
        if kwargs["owner_id"] is not None:
            rows = [
                row
                for row in rows
                if row.owner_id == kwargs["owner_id"]
                and row.namespace == kwargs["namespace"]
            ]
        if not kwargs["include_revoked"]:
            rows = [row for row in rows if not row.revoked]
        return rows[: kwargs["limit"]]

    async def list_subscriptions_page(self, _tx, **kwargs):
        self.calls.append(("list_subscriptions_page", kwargs))
        rows = self.subscriptions
        if kwargs["owner_id"] is not None:
            rows = [
                row
                for row in rows
                if row.owner_id == kwargs["owner_id"]
                and row.namespace == kwargs["namespace"]
            ]
        if not kwargs["include_revoked"]:
            rows = [row for row in rows if not row.revoked]
        after = kwargs.get("after")
        if after is not None:
            # Newest-first by ``created``, ascending ``id`` within one
            # instant — the same total order the real repositories use.
            rows = sorted(rows, key=lambda row: (-row.created.timestamp(), row.id))
            rows = [
                row
                for row in rows
                if (
                    row.created < after.created
                    or (row.created == after.created and row.id > after.id)
                )
            ]
        return rows[: kwargs["limit"]]

    async def get_subscription(self, _tx, **kwargs):
        self.calls.append(("get_subscription", kwargs))
        for row in self.subscriptions:
            if row.id != kwargs["subscription_id"]:
                continue
            if kwargs["owner_id"] is not None and (
                row.owner_id != kwargs["owner_id"]
                or row.namespace != kwargs["namespace"]
            ):
                continue
            return row
        return None

    async def revoke_subscription(self, _tx, **kwargs):
        self.calls.append(("revoke_subscription", kwargs))
        for index, row in enumerate(self.subscriptions):
            if row.id != kwargs["subscription_id"] or row.revoked:
                continue
            if kwargs["owner_id"] is not None and (
                row.owner_id != kwargs["owner_id"]
                or row.namespace != kwargs["namespace"]
            ):
                continue
            self.subscriptions[index] = dataclasses.replace(
                row,
                revoked=True,
                revoked_at=datetime.now(timezone.utc),
            )
            return True
        return False


class _WebhookBackend:
    supports_webhooks = False

    def __init__(self):
        self.webhooks = _WebhookRepo()

    @asynccontextmanager
    async def transactional(self):
        yield SimpleNamespace(conn=None)


def _install_webhooks(monkeypatch):
    import mnemos.core.lifecycle as lc

    backend = _WebhookBackend()
    monkeypatch.setattr(lc, "_pool", None)
    monkeypatch.setattr(lc, "_persistence_backend", backend)
    return backend.webhooks


def _install_public_dns(monkeypatch, wh):
    from mnemos.core import net_validation as webhook_validation

    async def _fake_resolve_addrs(host: str):
        return ["93.184.216.34"]

    monkeypatch.setattr(webhook_validation, "_resolve_addrs", _fake_resolve_addrs)


# ─── entities ────────────────────────────────────────────────────────────────


def test_entities_create_stamps_caller_namespace(monkeypatch):
    from mnemos.api.routes import entities as ent

    row = {
        "id": str(uuid.uuid4()), "entity_type": "person", "name": "alice",
        "description": None, "metadata": {},
        "created": "2026-04-24T00:00:00", "updated": "2026-04-24T00:00:00",
    }
    conn = _Conn(row=row)
    _install(monkeypatch, conn)

    # CROSS-T33: the route probes the deletion fence on the write's own
    # transaction and fails closed when the facade leaves it unwired. Wire a
    # "no active request" fence on the shared fake so this test characterises
    # the tenancy stamp, not the fence.
    from types import SimpleNamespace

    async def _no_active_fence(tx, *, target_user_id, target_namespace):
        return None

    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(
        type(lc._persistence_backend),
        "deletion_fence",
        property(lambda self: SimpleNamespace(active_for_scope=_no_active_fence)),
    )
    req = ent.EntityCreateRequest(entity_type="person", name="alice")
    asyncio.run(ent.create_entity(req, user=_alice("alice-ns")))

    # INSERT SQL + args: namespace column present, caller's namespace
    # passed positionally
    sql, args = conn.fetchrow_calls[-1]
    assert "namespace" in sql
    assert "alice-ns" in args


def test_entities_list_filters_by_owner_and_namespace(monkeypatch):
    from mnemos.api.routes import entities as ent

    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    asyncio.run(ent.list_entities(
        entity_type=None, search=None, limit=50,
        user=_alice("alice-ns"), owner_id=None, namespace=None,
    ))

    sql, args = conn.fetch_calls[-1]
    assert "owner_id=$" in sql
    assert "namespace=$" in sql
    assert "alice" in args
    assert "alice-ns" in args


def test_entities_list_rejects_cross_namespace_for_non_root(monkeypatch):
    from mnemos.api.routes import entities as ent

    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        asyncio.run(ent.list_entities(
            entity_type=None, search=None, limit=50,
            user=_alice("alice-ns"),
            owner_id=None, namespace="other-ns",
        ))
    assert exc.value.status_code == 403


def test_entities_list_root_may_target_any_namespace(monkeypatch):
    from mnemos.api.routes import entities as ent

    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    asyncio.run(ent.list_entities(
        entity_type=None, search=None, limit=50,
        user=_root(),
        owner_id="bob", namespace="bob-ns",
    ))
    _, args = conn.fetch_calls[-1]
    assert "bob" in args
    assert "bob-ns" in args


def test_entities_assert_owned_requires_matching_namespace(monkeypatch):
    """assert_owned_context (used by get/patch/link) must check BOTH owner
    and namespace for non-root. Cross-namespace access returns 404."""
    from mnemos.core.security import assert_owned_context

    conn = _Conn(row={"owner_id": "alice", "namespace": "other-ns"})

    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        asyncio.run(assert_owned_context(conn, "entities", str(uuid.uuid4()), _alice("alice-ns")))
    assert exc.value.status_code == 404


def test_entities_assert_owned_root_bypasses_namespace(monkeypatch):
    from mnemos.core.security import assert_owned_context

    conn = _Conn(row={"owner_id": "bob", "namespace": "bob-ns"})
    # Root call — should NOT raise
    result = asyncio.run(assert_owned_context(conn, "entities", str(uuid.uuid4()), _root()))
    assert (result.owner, result.namespace) == ("bob", "bob-ns")


# ─── webhooks ────────────────────────────────────────────────────────────────


def test_webhook_list_filters_by_owner_and_namespace(monkeypatch):
    from mnemos.api.routes import webhooks as wh

    repo = _install_webhooks(monkeypatch)
    result = asyncio.run(wh.list_webhooks(user=_alice("alice-ns"), include_revoked=False))
    _, args = repo.calls[-1]
    assert args["owner_id"] == "alice"
    assert args["namespace"] == "alice-ns"
    assert args["include_revoked"] is False
    assert result.count == 0
    assert result.webhooks == []


def test_webhook_list_root_sees_all_without_filter(monkeypatch):
    from mnemos.api.routes import webhooks as wh

    repo = _install_webhooks(monkeypatch)
    result = asyncio.run(wh.list_webhooks(user=_root(), include_revoked=False))
    _, args = repo.calls[-1]
    assert args["owner_id"] is None
    assert args["namespace"] is None
    assert result.count == 0
    assert result.webhooks == []


def test_webhook_get_filters_by_owner_and_namespace(monkeypatch):
    from mnemos.api.routes import webhooks as wh

    repo = _install_webhooks(monkeypatch)

    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        asyncio.run(wh.get_webhook(
            str(uuid.uuid4()), user=_alice("alice-ns"),
        ))
    assert exc.value.status_code == 404
    _, args = repo.calls[-1]
    assert args["owner_id"] == "alice"
    assert args["namespace"] == "alice-ns"


def test_webhook_revoke_filters_by_owner_and_namespace(monkeypatch):
    from mnemos.api.routes import webhooks as wh

    repo = _install_webhooks(monkeypatch)

    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        asyncio.run(wh.revoke_webhook(
            str(uuid.uuid4()), user=_alice("alice-ns"),
        ))
    assert exc.value.status_code == 404
    _, args = repo.calls[-1]
    assert args["owner_id"] == "alice"
    assert args["namespace"] == "alice-ns"


def test_webhook_create_rejects_cross_namespace_for_non_root(monkeypatch):
    """Pre-v3.2 a non-root user could pass request.namespace to create
    a webhook in another namespace. v3.2 closes this: 403."""
    from mnemos.api.routes import webhooks as wh

    _install_webhooks(monkeypatch)
    _install_public_dns(monkeypatch, wh)

    req = wh.WebhookCreateRequest(
        url="https://example.com/hook",
        events=["memory.created"],
        description=None,
        namespace="other-ns",
    )

    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        asyncio.run(wh.create_webhook(req, user=_alice("alice-ns")))
    assert exc.value.status_code == 403


def test_webhook_create_own_namespace_succeeds_for_non_root(monkeypatch):
    """Passing request.namespace that equals user.namespace is fine —
    only mismatched namespaces are rejected."""
    from mnemos.api.routes import webhooks as wh

    _install_webhooks(monkeypatch)
    _install_public_dns(monkeypatch, wh)

    req = wh.WebhookCreateRequest(
        url="https://example.com/hook",
        events=["memory.created"],
        description=None,
        namespace="alice-ns",  # same as caller's
    )

    resp = asyncio.run(wh.create_webhook(req, user=_alice("alice-ns")))
    assert resp.namespace == "alice-ns"
    assert resp.url == "https://example.com/hook"
    assert resp.events == ["memory.created"]
    assert resp.description is None
    assert resp.owner_id == "alice"
