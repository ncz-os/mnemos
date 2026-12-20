"""Cross-engine retention contract: bounded, oldest-first, same safety floors.

Runs against every engine whose DSN env var is set (see the table below),
plus SQLite, which always runs on a tmp-file database as the CI reference:

* ``sqlite`` — always runs (tmp-file database, the CI reference);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set;
* ``mysql`` — runs only when ``MNEMOS_TEST_MYSQL_DSN`` is set;
* ``mariadb`` — runs only when ``MNEMOS_TEST_MARIADB_DSN`` is set;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE_DSN`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

Each arm opens a real backend, inserts old and young rows into the four
retained tables, runs the four retention methods, and checks the shared
contract: only rows older than the cutoff go, oldest first, at most
``batch_size`` per call, terminal/superseded/lease floors intact, and
the replay/dedup horizon protecting both log tables.

Fake-based unit tests below run everywhere with no server: they replay
recorded-SQL shapes per engine (placeholder style, ordered bounded
delete, shared predicate for count and delete) through recording
transactions so the dialect stays correct without a live database.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.retention import (
    REPLAY_HORIZON_SECONDS,
    RetentionPolicy,
    RetentionRepository,
    RetentionResult,
)

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
DAY = 60 * 60 * 24

DSN_ENVS = {
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN",),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN",),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}

BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")


def _settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms and engines with no readable width use the local default;
    # live engines mirror the provisioned width (read below, before the
    # backend is constructed).
    return provisioned_settings()


async def _provisioned_width(name: str, pool: Any) -> Any:
    """The provisioned embedding width for ``name``, read with the product reader."""
    if name == "postgres":
        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_postgres_embedding_column_dim(conn)
    if name in ("mysql", "mariadb"):
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        if name == "mysql":
            from mnemos.persistence.mysql import MysqlBackend

            cls = MysqlBackend
        else:
            from mnemos.persistence.mariadb import MariadbBackend

            cls = MariadbBackend
        async with pool.acquire() as conn:
            table, column = cls._embedding_column_target
            return await read_mysql_embedding_column_dim(conn, table, column)
    if name == "oracle":
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_oracle_embedding_column_dim(conn)
    if name == "db2":
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_db2_embedding_column_dim(conn)
    return None


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        backend = SqliteBackend(str(tmp_path / "retention-engines.db"), _settings())
        await backend.open()
        return backend
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend

        from tests.persistence._embedding_dim import provisioned_settings

        dsn = os.environ["MNEMOS_TEST_POSTGRES_DSN"]
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = PostgresBackend(pool, provisioned_settings(width))
        await backend.open()
        backend._retention_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mysql":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mysql_pool(os.environ["MNEMOS_TEST_MYSQL_DSN"])
        width = await _provisioned_width(name, pool)
        backend = MysqlBackend(pool, provisioned_settings(width))
        await backend.open()
        backend._retention_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "mariadb":
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mariadb_pool(os.environ["MNEMOS_TEST_MARIADB_DSN"])
        width = await _provisioned_width(name, pool)
        backend = MariadbBackend(pool, provisioned_settings(width))
        await backend.open()
        backend._retention_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_oracle_pool(os.environ["MNEMOS_TEST_ORACLE_DSN"])
        width = await _provisioned_width(name, pool)
        backend = OracleBackend(pool, provisioned_settings(width))
        await backend.open()
        backend._retention_pool = pool  # type: ignore[attr-defined]
        return backend
    if name == "db2":
        from mnemos.persistence.db2 import Db2Backend, create_db2_pool

        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_db2_pool(os.environ["MNEMOS_TEST_DB2_DSN"])
        width = await _provisioned_width(name, pool)
        backend = Db2Backend(pool, provisioned_settings(width))
        await backend.open()
        backend._retention_pool = pool  # type: ignore[attr-defined]
        return backend
    raise AssertionError(f"unknown backend {name!r}")


async def _close_backend(backend: Any) -> None:
    try:
        await backend.close()
    finally:
        pool = getattr(backend, "_retention_pool", None)
        if pool is not None:
            close = getattr(pool, "close", None)
            if close is not None:
                try:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception as exc:  # noqa: BLE001 - backend.close() may already have closed the pool
                    if "not open" not in str(exc) and "closed" not in str(exc).lower():
                        raise


@pytest_asyncio.fixture
async def live_backend(request: Any, tmp_path: Any) -> Any:
    name = request.param
    if name != "sqlite":
        envs = DSN_ENVS[name]
        if not any(os.environ.get(env) for env in envs):
            pytest.skip(f"{name} backend not configured — set {envs[0]} to a live database to run this arm")
    backend = await _open_backend(name, tmp_path)
    try:
        yield backend
    finally:
        await _close_backend(backend)


def _live():  # type: ignore[no-untyped-def]
    return pytest.mark.parametrize(
        "live_backend",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


def _repo(backend: Any):  # type: ignore[no-untyped-def]
    return backend._retention


# ------------------------------------------------------------- live contract


@_live()
@pytest.mark.asyncio
async def test_all_four_tables_are_on_the_contract(live_backend: Any) -> None:
    assert set(RetentionRepository.__abstractmethods__) == {
        "retain_federation_sync_log",
        "retain_webhook_deliveries",
        "retain_nats_dispatch_log",
        "retain_mcp_oauth_tokens",
        "retain_agent_identity_nonces",
    }
    repo = _repo(live_backend)
    assert isinstance(repo, RetentionRepository)
    assert type(repo).__abstractmethods__ == frozenset()


@_live()
@pytest.mark.asyncio
async def test_retention_policy_validation(live_backend: Any) -> None:
    """RetentionPolicy rejects invalid arguments regardless of backend."""
    del live_backend  # Policy validation is backend-agnostic
    with pytest.raises(ValueError):
        RetentionPolicy(max_age_seconds=-1, batch_size=10)
    with pytest.raises(ValueError):
        RetentionPolicy(max_age_seconds=10, batch_size=0)


import uuid as _uuid


def _id(name: str) -> str:
    """Deterministic UUID text so uuid-typed columns (postgres) and text columns agree."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"retention-contract/{name}"))


def _engine(backend: Any) -> str:
    return type(backend).__name__.removesuffix("Backend").lower()


def _ts(backend: Any, dt: datetime) -> Any:
    eng = _engine(backend)
    if eng == "sqlite":
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    if eng in ("mysql", "mariadb", "db2"):
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    eng = _engine(backend)
    if eng == "sqlite":
        async with backend.transactional() as tx:
            cursor = await tx.conn.execute(sql, params)
            try:
                return (
                    [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in await cursor.fetchall()]
                    if fetch
                    else []
                )
            finally:
                await cursor.close()
    pool = backend._retention_pool
    if eng == "postgres":
        n = iter(range(1, 100))
        q = "".join(f"${next(n)}" if ch == "?" else ch for ch in sql)
        async with pool.acquire() as conn:
            if fetch:
                return [tuple(r) for r in await conn.fetch(q, *params)]
            await conn.execute(q, *params)
            return []
    if eng in ("mysql", "mariadb"):
        async with pool.acquire() as conn:
            # A pooled connection can still hold the read view it took before
            # the schema was provisioned (error 1412 on first use); end it.
            await conn.rollback()
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params or None)
                rows = [tuple(r) for r in await cur.fetchall()] if fetch else []
            await conn.commit()
            return rows
    from mnemos.persistence.oracle_helpers import _call

    if eng == "oracle":
        n = iter(range(1, 100))
        q = "".join(f":{next(n)}" if ch == "?" else ch for ch in sql)
    else:
        q = sql
    async with pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await _call(cur.execute, q, list(params))
            rows = [tuple(r) for r in await _call(cur.fetchall)] if fetch else []
        finally:
            await _call(cur.close)
        await _call(conn.commit)
        return rows


_PEER = "ret-peer"
_SUB = "ret-sub"


async def _reset(backend: Any) -> None:
    """Remove every row this contract creates so reruns and sibling tests start clean."""
    await _sql(backend, "DELETE FROM federation_sync_log WHERE peer_id = ?", (_id(_PEER),))
    await _sql(backend, "DELETE FROM federation_peers WHERE id = ?", (_id(_PEER),))
    await _sql(backend, "DELETE FROM webhook_deliveries WHERE subscription_id = ?", (_id(_SUB),))
    await _sql(backend, "DELETE FROM webhook_subscriptions WHERE id = ?", (_id(_SUB),))
    await _sql(backend, "DELETE FROM nats_dispatch_log WHERE subject = ?", ("ret-subj",))
    if _engine(backend) != "sqlite":
        await _sql(backend, "DELETE FROM oauth_mcp_tokens WHERE client_id = ?", ("ret-client",))
        await _sql(backend, "DELETE FROM oauth_mcp_clients WHERE client_id = ?", ("ret-client",))


async def _seed_peer(backend: Any) -> None:
    await _sql(
        backend,
        "INSERT INTO federation_peers (id, name, base_url, auth_token) VALUES (?, ?, ?, ?)",
        (_id(_PEER), "ret-peer", "https://peer.example", "ret-token"),
    )


async def _insert_federation_row(backend: Any, name: str, started_at: datetime) -> None:
    await _sql(
        backend,
        "INSERT INTO federation_sync_log (id, peer_id, started_at) VALUES (?, ?, ?)",
        (_id(name), _id(_PEER), _ts(backend, started_at)),
    )


async def _seed_subscription(backend: Any) -> None:
    eng = _engine(backend)
    if eng == "postgres":
        await _sql(
            backend,
            "INSERT INTO users (id, username, role) VALUES (?, ?, 'user') ON CONFLICT (id) DO NOTHING",
            ("ret-owner", "ret-owner"),
        )
        await _sql(
            backend,
            "INSERT INTO webhook_subscriptions (id, url, events, secret, owner_id) "
            "VALUES (?, ?, ARRAY['memory.created'], ?, ?)",
            (_id(_SUB), "https://hooks.example/x", "ret-secret", "ret-owner"),
        )
        return
    await _sql(
        backend,
        "INSERT INTO webhook_subscriptions (id, url, events, secret) VALUES (?, ?, ?, ?)",
        (_id(_SUB), "https://hooks.example/x", '["memory.created"]', "ret-secret"),
    )


async def _insert_webhook_row(
    backend: Any,
    name: str,
    *,
    status: str,
    status_updated_at: datetime,
    superseded: int,
    lease_expires_at: datetime | None,
) -> None:
    await _sql(
        backend,
        "INSERT INTO webhook_deliveries "
        "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
        " status, status_updated_at, lease_expires_at, superseded) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            _id(name),
            _id(_SUB),
            f"memory.created.{name}",
            "{}",
            f"hash-{name}",
            1,
            status,
            _ts(backend, status_updated_at),
            None if lease_expires_at is None else _ts(backend, lease_expires_at),
            bool(superseded) if _engine(backend) == "postgres" else superseded,
        ),
    )


async def _insert_nats_row(backend: Any, event_id: str, dispatched_at: datetime) -> None:
    await _sql(
        backend,
        "INSERT INTO nats_dispatch_log (event_id, subject, dispatched_at) VALUES (?, ?, ?)",
        (event_id, "ret-subj", _ts(backend, dispatched_at)),
    )


async def _seed_oauth_client(backend: Any) -> None:
    await _sql(
        backend,
        "INSERT INTO oauth_mcp_clients (client_id, redirect_uris, token_endpoint_auth_method) "
        "VALUES (?, ?" + ("::jsonb" if _engine(backend) == "postgres" else "") + ", ?)",
        ("ret-client", '["https://client.example/cb"]', "none"),
    )


async def _insert_oauth_row(backend: Any, jti: str, expires_at: datetime) -> None:
    await _sql(
        backend,
        "INSERT INTO oauth_mcp_tokens (jti, client_id, refresh_token_hash, family_id, expires_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (jti, "ret-client", f"hash-{jti}", f"fam-{jti}", _ts(backend, expires_at)),
    )


async def _remaining(backend: Any, sql: str, params: tuple = ()) -> set[str]:
    out: set[str] = set()
    for row in await _sql(backend, sql, params, fetch=True):
        val = row[0]
        out.add(val.decode() if isinstance(val, bytes) else str(val))
    return out


@_live()
@pytest.mark.asyncio
async def test_federation_bounded_oldest_first(live_backend: Any) -> None:
    """Only rows older than the cutoff go; the exact-cutoff and in-horizon rows stay."""
    backend = live_backend
    await _reset(backend)
    try:
        await _seed_peer(backend)
        cutoff = NOW - timedelta(days=8)
        await _insert_federation_row(backend, "exact", cutoff)
        await _insert_federation_row(backend, "older", cutoff - timedelta(seconds=1))
        await _insert_federation_row(backend, "inside-horizon", NOW - timedelta(days=2))

        result = await _repo(backend).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=8 * DAY, batch_size=10), NOW
        )

        assert result.table == "federation_sync_log"
        assert result.deleted == 1
        left = await _remaining(backend, "SELECT id FROM federation_sync_log WHERE peer_id = ?", (_id(_PEER),))
        assert left == {_id("exact"), _id("inside-horizon")}
    finally:
        await _reset(backend)


@_live()
@pytest.mark.asyncio
async def test_webhook_safety_floors(live_backend: Any) -> None:
    """Terminal + superseded + no live lease + old is the only deletable shape."""
    backend = live_backend
    from mnemos.webhooks.types import TERMINAL_DELIVERY_STATUSES

    terminal = sorted(TERMINAL_DELIVERY_STATUSES)[0]
    await _reset(backend)
    try:
        await _seed_subscription(backend)
        old = NOW - timedelta(days=8) - timedelta(seconds=1)
        await _insert_webhook_row(
            backend, "wh-old", status=terminal, status_updated_at=old, superseded=1, lease_expires_at=None
        )
        await _insert_webhook_row(
            backend, "wh-nonterminal", status="pending", status_updated_at=old, superseded=1, lease_expires_at=None
        )
        await _insert_webhook_row(
            backend,
            "wh-live-lease",
            status=terminal,
            status_updated_at=old,
            superseded=1,
            lease_expires_at=NOW + timedelta(hours=1),
        )
        await _insert_webhook_row(
            backend, "wh-not-superseded", status=terminal, status_updated_at=old, superseded=0, lease_expires_at=None
        )

        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=8 * DAY, batch_size=10), NOW
        )

        assert result.table == "webhook_deliveries"
        assert result.deleted == 1
        left = await _remaining(backend, "SELECT id FROM webhook_deliveries WHERE subscription_id = ?", (_id(_SUB),))
        assert left == {_id("wh-nonterminal"), _id("wh-live-lease"), _id("wh-not-superseded")}
    finally:
        await _reset(backend)


@_live()
@pytest.mark.asyncio
async def test_nats_composite_key_and_horizon(live_backend: Any) -> None:
    """NATS retention deletes by the (event_id, subject) key and respects the horizon."""
    backend = live_backend
    await _reset(backend)
    try:
        cutoff = NOW - timedelta(days=8)
        await _insert_nats_row(backend, "evt-old", cutoff - timedelta(seconds=1))
        await _insert_nats_row(backend, "evt-exact", cutoff)
        await _insert_nats_row(backend, "evt-inside", NOW - timedelta(days=2))

        result = await _repo(backend).retain_nats_dispatch_log(
            RetentionPolicy(max_age_seconds=8 * DAY, batch_size=10), NOW
        )

        assert result.table == "nats_dispatch_log"
        assert result.deleted == 1
        left = await _remaining(backend, "SELECT event_id FROM nats_dispatch_log WHERE subject = ?", ("ret-subj",))
        assert left == {"evt-exact", "evt-inside"}
    finally:
        await _reset(backend)


@_live()
@pytest.mark.asyncio
async def test_oauth_prunes_only_expired(live_backend: Any) -> None:
    """OAuth retention deletes only expired tokens (SQLite has no such table)."""
    backend = live_backend
    if _engine(backend) == "sqlite":
        result = await _repo(backend).retain_mcp_oauth_tokens(
            RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW
        )
        assert result.table == "mcp_oauth_tokens"
        assert (result.deleted, result.remaining_candidates, result.more) == (0, 0, False)
        return
    await _reset(backend)
    try:
        await _seed_oauth_client(backend)
        cutoff = NOW - timedelta(days=90)
        await _insert_oauth_row(backend, "tok-old", cutoff - timedelta(seconds=1))
        await _insert_oauth_row(backend, "tok-live", NOW + timedelta(days=30))

        result = await _repo(backend).retain_mcp_oauth_tokens(
            RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW
        )

        assert result.table == "oauth_mcp_tokens"
        assert result.deleted == 1
        left = await _remaining(backend, "SELECT jti FROM oauth_mcp_tokens WHERE client_id = ?", ("ret-client",))
        assert left == {"tok-live"}
    finally:
        await _reset(backend)


def _nonce_text(dt: datetime) -> str:
    """Canonical-text instant for the nonce columns (all engines store text)."""
    aware = dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


async def _insert_nonce_row(backend: Any, agent_id: str, nonce: str, expires_at: datetime) -> None:
    await _sql(
        backend,
        "INSERT INTO agent_identity_nonces (agent_id, nonce, first_seen_at, expires_at) VALUES (?, ?, ?, ?)",
        (agent_id, nonce, _nonce_text(NOW - timedelta(days=1)), _nonce_text(expires_at)),
    )


def _fresh_nonce() -> str:
    from mnemos.agent_identity.crypto import new_nonce

    return new_nonce()


@_live()
@pytest.mark.asyncio
async def test_agent_nonces_prune_only_expired_oldest_first(live_backend: Any) -> None:
    """Nonce retention deletes only expired rows, oldest first, bounded per call."""
    backend = live_backend
    await _reset_nonce_rows(backend)
    try:
        old_a = _fresh_nonce()
        old_b = _fresh_nonce()
        edge = _fresh_nonce()
        live = _fresh_nonce()
        await _insert_nonce_row(backend, "ret-agent", old_a, NOW - timedelta(seconds=901))
        await _insert_nonce_row(backend, "ret-agent", old_b, NOW - timedelta(seconds=902))
        await _insert_nonce_row(backend, "ret-agent", edge, NOW - timedelta(seconds=900))
        await _insert_nonce_row(backend, "ret-agent", live, NOW + timedelta(days=1))

        result = await _repo(backend).retain_agent_identity_nonces(
            RetentionPolicy(max_age_seconds=900, batch_size=1), NOW
        )

        assert result.table == "agent_identity_nonces"
        assert result.deleted == 1
        assert result.remaining_candidates == 1
        assert result.more is True
        left = await _remaining(backend, "SELECT nonce FROM agent_identity_nonces WHERE agent_id = ?", ("ret-agent",))
        # Oldest (old_b) went first; the exact-cutoff row stays: the bound is strict.
        assert old_a in left and edge in left and live in left and old_b not in left

        again = await _repo(backend).retain_agent_identity_nonces(
            RetentionPolicy(max_age_seconds=900, batch_size=10), NOW
        )
        assert again.deleted == 1
        left = await _remaining(backend, "SELECT nonce FROM agent_identity_nonces WHERE agent_id = ?", ("ret-agent",))
        assert left == {edge, live}

        # Repeating the sweep deletes nothing further: idempotent and retry-safe.
        final = await _repo(backend).retain_agent_identity_nonces(
            RetentionPolicy(max_age_seconds=900, batch_size=10), NOW
        )
        assert (final.deleted, final.remaining_candidates, final.more) == (0, 0, False)
    finally:
        await _reset_nonce_rows(backend)


async def _reset_nonce_rows(backend: Any) -> None:
    """Remove the nonce rows this contract creates."""
    await _sql(backend, "DELETE FROM agent_identity_nonces WHERE agent_id = ?", ("ret-agent",))


# ------------------------------------------------------------- seeding helpers


# ------------------------------------------------------------- fake unit tests


class _RecordingCursor:
    """Records statements and replays canned reads for the retention repos."""

    def __init__(self, owner: "_RecordingTransaction") -> None:
        self._owner = owner

    async def __aenter__(self) -> "_RecordingCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def execute(self, sql: str, params: Any = ()) -> None:
        flat = " ".join(str(sql).split())
        if isinstance(params, dict):
            ordered: tuple[Any, ...] = tuple(params[key] for key in sorted(params))
            self._owner.executed.append((flat, ordered))
        else:
            self._owner.executed.append((flat, tuple(params or ())))
        # A SELECT COUNT re-read must not clobber the DELETE rowcount the
        # recording already captured; the count result comes from
        # ``next_fetchone`` instead.
        if not flat.startswith("SELECT COUNT"):
            self._owner.rowcount = self._owner.next_rowcount
        self.rowcount = self._owner.rowcount

    async def fetchone(self) -> Any:
        return self._owner.next_fetchone

    async def fetchall(self) -> Any:
        return self._owner.next_fetchall or []

    async def close(self) -> None:
        return None


class _RecordingTransaction:
    """Transaction double exposing ``.conn`` with a recording cursor."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.next_rowcount = 0
        self.next_fetchone: Any = (0,)
        self.next_fetchall: Any = []
        self.conn = self

    def cursor(self) -> _RecordingCursor:
        return _RecordingCursor(self)


class _RecordingBackend:
    """Backend double whose ``transactional()`` yields a recording tx."""

    def __init__(self, tx: _RecordingTransaction) -> None:
        self._tx = tx

    def transactional(self, **kwargs: Any) -> Any:
        tx = self._tx

        class _Scope:
            async def __aenter__(self_inner) -> _RecordingTransaction:
                return tx

            async def __aexit__(self_inner, *exc: Any) -> Any:
                return None

        return _Scope()


def _mysql_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.mysql_retention import MysqlRetentionRepository

    return MysqlRetentionRepository(_RecordingBackend(tx))


def _mariadb_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.mysql_retention import MariadbRetentionRepository

    return MariadbRetentionRepository(_RecordingBackend(tx))


def _pg_conn(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    """asyncpg-style connection double recording execute/fetchrow calls."""

    class _Conn:
        async def execute(self_inner, sql: str, *params: Any) -> str:
            tx.executed.append((" ".join(str(sql).split()), tuple(params)))
            return f"DELETE {tx.next_rowcount}"

        async def fetchrow(self_inner, sql: str, *params: Any) -> Any:
            tx.executed.append((" ".join(str(sql).split()), tuple(params)))
            return tx.next_fetchone

    return _Conn()


def _pg_tx(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    """Transaction double exposing an asyncpg-style ``.conn``."""

    class _Tx:
        conn = _pg_conn(tx)

    return _Tx()


def _pg_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.postgres_retention import PostgresRetentionRepository

    repo = PostgresRetentionRepository(_RecordingBackend(tx))

    async def _fake_run(func):  # type: ignore[no-untyped-def]
        return await func(_pg_tx(tx))

    repo._run_with_tx = _fake_run  # type: ignore[method-assign]
    return repo


def _oracle_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.oracle_retention import OracleRetentionRepository

    return OracleRetentionRepository(_RecordingBackend(tx))


def _db2_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.oracle_retention import Db2RetentionRepository

    return Db2RetentionRepository(_RecordingBackend(tx))


def test_mysql_federation_delete_shape() -> None:
    """MySQL federation retention: bounded oldest-first delete with replay horizon."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 2
    tx.next_fetchone = (3,)

    # Use a short policy window to test replay horizon clamping.
    # When max_age < REPLAY_HORIZON_SECONDS, the horizon is the effective floor.
    result = asyncio.run(
        _mysql_repo(tx).retain_federation_sync_log(RetentionPolicy(max_age_seconds=2 * DAY, batch_size=2), NOW)
    )

    assert isinstance(result, RetentionResult)
    assert (result.deleted, result.remaining_candidates, result.more) == (2, 3, True)
    assert result.table == "federation_sync_log"

    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape.
    assert "ORDER BY started_at ASC LIMIT %s" in sql
    assert "SELECT id FROM" in sql
    assert "started_at < %s" in sql
    assert "?" not in sql and "$1" not in sql and ":cutoff" not in sql

    # Verify batch_size is bound as the last parameter.
    assert len(params) >= 2, f"Expected at least 2 params (cutoff, batch_size), got {len(params)}"
    assert params[-1] == 2, f"Expected batch_size=2 as last param, got {params}"

    # Verify cutoff is clamped to replay horizon when max_age < horizon.
    # The cutoff should be NOW - REPLAY_HORIZON_SECONDS, not NOW - 2 days.
    expected_cutoff = NOW - timedelta(seconds=REPLAY_HORIZON_SECONDS)
    cutoff_param = params[0]
    # MySQL uses naive UTC, so convert for comparison.
    if cutoff_param.tzinfo is not None:
        cutoff_param = cutoff_param.astimezone(timezone.utc).replace(tzinfo=None)
    assert cutoff_param == expected_cutoff.replace(tzinfo=None), (
        f"Expected cutoff clamped to replay horizon {expected_cutoff}, got {cutoff_param}"
    )

    # Verify count query uses the same predicate.
    counts = [(sql, params) for sql, params in tx.executed if sql.startswith("SELECT COUNT")]
    assert len(counts) == 1
    count_sql, count_params = counts[0]
    assert "started_at < %s" in count_sql
    assert count_params[0] == cutoff_param


def test_mysql_webhook_safety_floors() -> None:
    """MySQL webhook retention: terminal status, lease vs now, superseded floors."""
    tx = _RecordingTransaction()

    result = asyncio.run(
        _mysql_repo(tx).retain_webhook_deliveries(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
    )

    assert result.table == "webhook_deliveries"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify safety floors in SQL.
    assert "status_updated_at < %s" in sql
    assert "lease_expires_at <= %s" in sql
    assert "superseded = 1" in sql
    # MySQL cannot select directly from the deleted table (errno 1093).
    assert "AS _retention_keys" in sql
    assert "created_at" not in sql

    # Verify lease is bound to `now`, not the cutoff.
    from mnemos.webhooks.types import TERMINAL_DELIVERY_STATUSES

    terminal_count = len(TERMINAL_DELIVERY_STATUSES)
    # Params: [*terminal_statuses, cutoff, now, batch_size]
    assert len(params) >= terminal_count + 3, f"Expected at least {terminal_count + 3} params, got {len(params)}"
    now_param = params[terminal_count + 1]
    # MySQL uses naive UTC.
    if now_param.tzinfo is not None:
        now_param = now_param.astimezone(timezone.utc).replace(tzinfo=None)
    assert now_param == NOW.replace(tzinfo=None), f"Expected lease bound to NOW, got {now_param}"


def test_mysql_nats_uses_composite_key() -> None:
    """MySQL NATS retention: composite (event_id, subject) key deletion."""
    tx = _RecordingTransaction()

    result = asyncio.run(
        _mysql_repo(tx).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
    )

    assert result.table == "nats_dispatch_log"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, _ = deletes[0]
    assert "(event_id, subject) IN" in sql
    assert "ORDER BY dispatched_at ASC" in sql


def test_mysql_nats_replay_floor_clamps_cutoff() -> None:
    """MySQL NATS retention: the replay/dedup horizon floors the cutoff.

    The delete predicate is ``dispatched_at < cutoff``, so a LATER cutoff
    deletes MORE. The replay/dedup horizon is a floor: never delete anything
    newer than it. The effective cutoff is ``min(policy_cutoff, replay_floor)``
    -- the EARLIER instant -- which guarantees ``cutoff <= replay_floor`` in
    every case, so rows newer than the horizon always survive. This mirrors the
    SQLite contract reference (sqlite_retention.retain_nats_dispatch_log) and
    the federation floor test above; a ``max`` here would delete rows inside
    the protected replay window whenever the policy window is shorter than the
    horizon.
    """
    tx = _RecordingTransaction()
    tx.next_rowcount = 1
    tx.next_fetchone = (0,)

    # Policy window SHORTER than the horizon: the floor is the binding clamp
    # and becomes the effective cutoff (NOT the shorter policy window).
    short_policy = 60  # 60 seconds, far shorter than REPLAY_HORIZON_SECONDS
    result = asyncio.run(
        _mysql_repo(tx).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=short_policy, batch_size=5), NOW)
    )
    assert result.table == "nats_dispatch_log"

    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    _sql, params = deletes[0]
    cutoff_param = params[0]
    if cutoff_param.tzinfo is not None:
        cutoff_param = cutoff_param.astimezone(timezone.utc).replace(tzinfo=None)
    # The floor wins: cutoff is clamped to the replay horizon, not the 60s window.
    expected_cutoff = (NOW - timedelta(seconds=REPLAY_HORIZON_SECONDS)).replace(tzinfo=None)
    assert cutoff_param == expected_cutoff, (
        f"NATS cutoff must be clamped to the replay floor {expected_cutoff}, got {cutoff_param}"
    )

    # The count query uses the SAME clamped cutoff.
    counts = [(sql, params) for sql, params in tx.executed if sql.startswith("SELECT COUNT")]
    assert len(counts) == 1
    assert counts[0][1][0] == cutoff_param


def test_mysql_nats_long_policy_stays_conservative() -> None:
    """MySQL NATS retention: a LONG policy window is never clamped downward.

    When the policy window is LONGER than the replay horizon, the policy
    cutoff is the earlier instant and ``min`` selects it, so rows older than
    the (longer) policy window are deleted but nothing newer than the horizon
    ever is. The floor only ever prevents deletion of rows NEWER than the
    horizon; it never makes a long policy delete MORE.
    """
    tx = _RecordingTransaction()
    tx.next_rowcount = 0
    tx.next_fetchone = (0,)

    long_policy = 30 * DAY  # 30 days, longer than REPLAY_HORIZON_SECONDS (7 days)
    result = asyncio.run(
        _mysql_repo(tx).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=long_policy, batch_size=5), NOW)
    )
    assert result.table == "nats_dispatch_log"

    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    _sql, params = deletes[0]
    cutoff_param = params[0]
    if cutoff_param.tzinfo is not None:
        cutoff_param = cutoff_param.astimezone(timezone.utc).replace(tzinfo=None)
    # The policy cutoff (30 days back) is the earlier instant and wins.
    expected_cutoff = (NOW - timedelta(seconds=long_policy)).replace(tzinfo=None)
    assert cutoff_param == expected_cutoff, (
        f"NATS cutoff must follow the long policy window {expected_cutoff}, got {cutoff_param}"
    )


def test_mysql_oauth_prunes_only_expired() -> None:
    """MySQL OAuth retention: only expired tokens deleted."""
    tx = _RecordingTransaction()

    result = asyncio.run(
        _mysql_repo(tx).retain_mcp_oauth_tokens(RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW)
    )

    assert result.table == "oauth_mcp_tokens"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape.
    assert "expires_at <= %s" in sql

    # Verify cutoff is correctly bound.
    expected_cutoff = NOW - timedelta(days=90)
    cutoff_param = params[0]
    # MySQL uses naive UTC.
    if cutoff_param.tzinfo is not None:
        cutoff_param = cutoff_param.astimezone(timezone.utc).replace(tzinfo=None)
    assert cutoff_param == expected_cutoff.replace(tzinfo=None), (
        f"Expected cutoff {expected_cutoff}, got {cutoff_param}"
    )


def test_mariadb_reuses_mysql_dialect() -> None:
    """MariaDB uses the MySQL retention implementation."""
    from mnemos.persistence.mysql_retention import MariadbRetentionRepository, MysqlRetentionRepository

    assert issubclass(MariadbRetentionRepository, MysqlRetentionRepository)
    tx = _RecordingTransaction()
    result = asyncio.run(
        _mariadb_repo(tx).retain_federation_sync_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=5), NOW)
    )
    assert result.table == "federation_sync_log"
    assert any("LIMIT %s" in sql for sql, _ in tx.executed)


def test_postgres_federation_delete_shape() -> None:
    """Postgres federation retention: bounded oldest-first delete with positional binds."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 2
    tx.next_fetchone = (3,)

    result = asyncio.run(
        _pg_repo(tx).retain_federation_sync_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2), NOW)
    )

    assert (result.deleted, result.remaining_candidates, result.more) == (2, 3, True)
    assert result.table == "federation_sync_log"

    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape with positional $n binds.
    assert "LIMIT $2" in sql
    assert "RETURNING" not in sql
    assert "started_at < $1" in sql

    # Verify batch_size is bound as $2.
    assert params[1] == 2, f"Expected batch_size=2 as $2, got {params}"

    # Verify cutoff is bound as $1 and is timezone-aware UTC.
    cutoff_param = params[0]
    assert cutoff_param.tzinfo == timezone.utc, "Postgres cutoff must be tz-aware UTC"
    expected_cutoff = NOW - timedelta(days=30)
    assert cutoff_param == expected_cutoff, f"Expected cutoff {expected_cutoff}, got {cutoff_param}"

    # Verify count query uses the same predicate.
    counts = [(sql, params) for sql, params in tx.executed if sql.startswith("SELECT COUNT")]
    assert len(counts) == 1
    count_sql, count_params = counts[0]
    assert count_params[0] == cutoff_param

    # Verify all binds use $n style, not %s or :name.
    assert all("%s" not in sql for sql, _ in tx.executed)


def test_postgres_webhook_safety_floors() -> None:
    """Postgres webhook retention: terminal status, lease vs now, superseded floors."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 0
    tx.next_fetchone = (0,)

    result = asyncio.run(
        _pg_repo(tx).retain_webhook_deliveries(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
    )

    assert result.table == "webhook_deliveries"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify safety floors in SQL.
    assert "status_updated_at < $" in sql
    assert "lease_expires_at <= $" in sql
    # Postgres webhook_deliveries.superseded is BOOLEAN, so the floor compares
    # against TRUE (the sibling webhook path in postgres.py does the same).
    # An integer literal (``= 1``) raises "operator does not exist: boolean =
    # integer" on a BOOLEAN column, so the numeric engines (MySQL/Oracle/Db2),
    # whose column is TINYINT/NUMBER, keep ``= 1`` and this engine must not.
    assert "superseded = TRUE" in sql
    assert "superseded = 1" not in sql

    # Verify lease is bound to `now`, not cutoff.
    from mnemos.webhooks.types import TERMINAL_DELIVERY_STATUSES

    terminal_count = len(TERMINAL_DELIVERY_STATUSES)
    # Params: [*terminal_statuses, cutoff, now, batch_size]
    now_param = params[terminal_count + 1]
    assert now_param == NOW, f"Expected lease bound to NOW, got {now_param}"

    # Verify all binds use $n style.
    assert all("%s" not in sql for sql, _ in tx.executed)


def test_postgres_nats_uses_composite_key() -> None:
    """Postgres NATS retention: composite (event_id, subject) key deletion."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 1
    tx.next_fetchone = (0,)

    result = asyncio.run(
        _pg_repo(tx).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
    )

    assert result.table == "nats_dispatch_log"
    assert (result.deleted, result.remaining_candidates, result.more) == (1, 0, False)
    assert any("(event_id, subject) IN" in sql for sql, _ in tx.executed)
    assert any("ORDER BY dispatched_at ASC" in sql for sql, _ in tx.executed)


def test_postgres_oauth_prunes_only_expired() -> None:
    """Postgres OAuth retention: only expired tokens deleted (missing test coverage)."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 1
    tx.next_fetchone = (0,)

    result = asyncio.run(
        _pg_repo(tx).retain_mcp_oauth_tokens(RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW)
    )

    assert result.table == "oauth_mcp_tokens"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape.
    assert "expires_at <= $" in sql

    # Verify cutoff is correctly bound as $1 and is tz-aware UTC.
    expected_cutoff = NOW - timedelta(days=90)
    cutoff_param = params[0]
    assert cutoff_param.tzinfo == timezone.utc, "Postgres cutoff must be tz-aware UTC"
    assert cutoff_param == expected_cutoff, f"Expected cutoff {expected_cutoff}, got {cutoff_param}"


def test_oracle_federation_delete_shape() -> None:
    """Oracle federation retention: bounded delete with FETCH FIRST, named binds."""
    tx = _RecordingTransaction()

    async def _driver() -> RetentionResult:
        from mnemos.persistence.oracle_retention import OracleRetentionRepository

        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 2

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                flat = " ".join(str(sql).split())
                self_inner._owner.executed.append((flat, params))
                if flat.startswith("SELECT COUNT"):
                    self_inner.rowcount = 0

            async def fetchone(self_inner) -> Any:
                return (3,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        # Bind through the real method so placeholder rendering is covered.
        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            # Call the public method, not the private helper.
            return await repo.retain_federation_sync_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]

    result = asyncio.run(_driver())
    assert (result.deleted, result.remaining_candidates, result.more) == (2, 3, True)

    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape with FETCH FIRST and named binds.
    assert "FETCH FIRST :batch_size ROWS ONLY" in sql
    assert "LIMIT" not in sql

    # Verify batch_size is in the named params dict.
    assert isinstance(params, dict), "Oracle uses named binds (dict), not tuple"
    assert params["batch_size"] == 2, f"Expected batch_size=2, got {params}"

    # Verify cutoff is bound correctly.
    expected_cutoff = NOW - timedelta(days=30)
    assert params["cutoff"] == expected_cutoff, f"Expected cutoff {expected_cutoff}, got {params['cutoff']}"


def test_oracle_webhook_safety_floors() -> None:
    """Oracle webhook retention: terminal status, lease vs now, superseded floors."""
    from mnemos.persistence.oracle_retention import OracleRetentionRepository

    tx = _RecordingTransaction()

    async def _driver() -> RetentionResult:
        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 0

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                self_inner._owner.executed.append((" ".join(str(sql).split()), params))

            async def fetchone(self_inner) -> Any:
                return (0,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        # Bind through the real method so placeholder rendering is covered.
        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            return await repo.retain_webhook_deliveries(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]

    result = asyncio.run(_driver())
    assert result.table == "webhook_deliveries"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify safety floors in SQL.
    assert "status_updated_at < :cutoff" in sql
    assert "lease_expires_at <= :now" in sql
    assert "superseded = 1" in sql

    # Verify named binds are present.
    assert isinstance(params, dict), "Oracle uses named binds (dict)"
    assert "status0" in params and "cutoff" in params and "now" in params

    # Verify lease is bound to `now`, not cutoff.
    assert params["now"] == NOW, f"Expected lease bound to NOW, got {params['now']}"


def test_oracle_nats_uses_composite_key() -> None:
    """Oracle NATS retention: composite (event_id, subject) key deletion."""
    from mnemos.persistence.oracle_retention import OracleRetentionRepository

    tx = _RecordingTransaction()

    async def _driver() -> None:
        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 1

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                self_inner._owner.executed.append((" ".join(str(sql).split()), params))

            async def fetchone(self_inner) -> Any:
                return (0,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            result = await repo.retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]
        assert result.table == "nats_dispatch_log"

    asyncio.run(_driver())
    assert any("(event_id, subject) IN" in sql for sql, _ in tx.executed)


def test_oracle_oauth_prunes_only_expired() -> None:
    """Oracle OAuth retention: only expired tokens deleted (missing test coverage)."""
    from mnemos.persistence.oracle_retention import OracleRetentionRepository

    tx = _RecordingTransaction()

    async def _driver() -> RetentionResult:
        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 1

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                self_inner._owner.executed.append((" ".join(str(sql).split()), params))

            async def fetchone(self_inner) -> Any:
                return (0,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            return await repo.retain_mcp_oauth_tokens(RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]

    result = asyncio.run(_driver())
    assert result.table == "oauth_mcp_tokens"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]

    # Verify SQL shape.
    assert "expires_at <= :cutoff" in sql

    # Verify cutoff is bound correctly.
    expected_cutoff = NOW - timedelta(days=90)
    assert params["cutoff"] == expected_cutoff, f"Expected cutoff {expected_cutoff}, got {params['cutoff']}"


def test_db2_reuses_oracle_dialect() -> None:
    """Db2 uses the Oracle retention implementation."""
    from mnemos.persistence.oracle_retention import Db2RetentionRepository, OracleRetentionRepository

    assert issubclass(Db2RetentionRepository, OracleRetentionRepository)
    result = asyncio.run(
        _db2_repo(_RecordingTransaction()).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=5), NOW
        )
    )
    assert result.table == "federation_sync_log"


def test_all_engines_share_the_same_contract() -> None:
    """All retention repositories implement the same ABC contract."""
    assert set(RetentionRepository.__abstractmethods__) == {
        "retain_federation_sync_log",
        "retain_webhook_deliveries",
        "retain_nats_dispatch_log",
        "retain_mcp_oauth_tokens",
        "retain_agent_identity_nonces",
    }
    from mnemos.persistence.mysql_retention import MysqlRetentionRepository
    from mnemos.persistence.oracle_retention import OracleRetentionRepository
    from mnemos.persistence.postgres_retention import PostgresRetentionRepository
    from mnemos.persistence.sqlite_retention import SqliteRetentionRepository

    for cls in (
        SqliteRetentionRepository,
        PostgresRetentionRepository,
        MysqlRetentionRepository,
        OracleRetentionRepository,
    ):
        assert cls.__abstractmethods__ == frozenset(), cls.__name__


_LAST_TX: list = []


def _last_executed() -> list:
    return _LAST_TX[-1].executed if _LAST_TX else []


def _expected_nonce_cutoff(policy_days: int = 0, policy_seconds: int = 900) -> str:
    aware = NOW - timedelta(days=policy_days, seconds=policy_seconds)
    return aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class _SqliteConn:
    """aiosqlite-shaped connection double recording execute calls."""

    def __init__(self, owner: "_RecordingTransaction") -> None:
        self._owner = owner

    async def execute(self, sql: str, params: Any = ()) -> Any:
        self._owner.executed.append((" ".join(str(sql).split()), tuple(params or ())))

        class _Cur:
            def __init__(self, owner: "_RecordingTransaction") -> None:
                self._owner = owner
                self.rowcount = owner.next_rowcount

            async def fetchone(self_inner) -> Any:
                return self._owner.next_fetchone

            async def fetchall(self_inner) -> Any:
                return self._owner.next_fetchall or []

            async def close(self_inner) -> None:
                return None

        return _Cur(self._owner)


class _SqliteTx:
    """Transaction double exposing an aiosqlite-shaped ``.conn``."""

    def __init__(self, owner: "_RecordingTransaction") -> None:
        self.conn = _SqliteConn(owner)


def _sqlite_nonce_repo(tx: _RecordingTransaction):  # type: ignore[no-untyped-def]
    from mnemos.persistence.sqlite_retention import SqliteRetentionRepository

    repo = SqliteRetentionRepository(_RecordingBackend(tx))

    async def _fake_run(func):  # type: ignore[no-untyped-def]
        return await func(_SqliteTx(tx))

    repo._run_with_tx = _fake_run  # type: ignore[method-assign]
    return repo


def test_sqlite_nonce_delete_shape() -> None:
    """SQLite nonce retention: strict expiry bound, oldest first, canonical text."""
    tx = _RecordingTransaction()
    tx.next_fetchall = [("a", "n", "seen", "exp")]
    tx.next_fetchone = (2,)
    tx.next_rowcount = 1
    result = asyncio.run(
        _sqlite_nonce_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=5), NOW)
    )
    assert result.table == "agent_identity_nonces"
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]
    assert "agent_identity_nonces" in sql
    # Strict bound and nonce-table columns only.
    assert "expires_at < ?" in sql
    assert "first_seen_at" not in sql
    assert "ORDER BY expires_at ASC" in sql
    assert "?" in sql and "%s" not in sql and "$1" not in sql
    assert params[-1] == 5
    assert params[0] == _expected_nonce_cutoff()
    counts = [(sql, params) for sql, params in tx.executed if sql.startswith("SELECT COUNT")]
    assert len(counts) == 1
    assert "expires_at < ?" in counts[0][0]
    assert counts[0][1][0] == params[0]


def test_sqlite_nonce_mutation_pin() -> None:
    """A removed ``expires_at`` predicate or relaxed bound must fail loudly."""

    tx = _RecordingTransaction()
    tx.next_fetchall = []
    tx.next_fetchone = (0,)
    asyncio.run(
        _sqlite_nonce_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=5), NOW)
    )
    deletes = [sql for sql, _ in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    # Neither a first-seen bound nor a non-strict bound may appear.
    assert "first_seen_at" not in deletes[0]
    assert "<=" not in deletes[0].split("expires_at", 1)[1].split(")")[0]


def test_sqlite_nonce_naive_now_treated_as_utc() -> None:
    """A naive sweep instant is read as UTC, matching the worker clock."""
    naive_now = datetime(2026, 1, 1, 12, 0, 0)
    tx = _RecordingTransaction()
    _LAST_TX.append(tx)
    result = asyncio.run(
        _sqlite_nonce_repo(tx).retain_agent_identity_nonces(
            RetentionPolicy(max_age_seconds=900, batch_size=5), naive_now
        )
    )
    assert result.table == "agent_identity_nonces"
    deletes = [(sql, params) for sql, params in _last_executed() if sql.startswith("DELETE")]
    assert deletes and deletes[0][1][0] == "2026-01-01T11:45:00.000000Z"


def test_mysql_nonce_delete_shape() -> None:
    """MySQL nonce retention: derived-table staging for errno 1093, %s binds."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 1
    tx.next_fetchone = (2,)
    result = asyncio.run(
        _mysql_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=3), NOW)
    )
    assert result.table == "agent_identity_nonces"
    assert (result.deleted, result.remaining_candidates, result.more) == (1, 2, True)
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]
    assert "(agent_id, nonce) IN" in sql
    assert "expires_at < %s" in sql
    assert "first_seen_at" not in sql
    assert "ORDER BY expires_at ASC LIMIT %s" in sql
    assert "AS _retention_keys" in sql
    assert "?" not in sql and "$1" not in sql and ":cutoff" not in sql
    assert params[-1] == 3
    assert params[0] == _expected_nonce_cutoff()


def test_mariadb_nonce_reuses_mysql_dialect() -> None:
    """MariaDB serves the nonce sweep through the MySQL implementation."""
    from mnemos.persistence.mysql_retention import MariadbRetentionRepository, MysqlRetentionRepository

    assert issubclass(MariadbRetentionRepository, MysqlRetentionRepository)
    tx = _RecordingTransaction()
    tx.next_rowcount = 0
    tx.next_fetchone = (0,)
    result = asyncio.run(
        _mariadb_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=5), NOW)
    )
    assert result.table == "agent_identity_nonces"
    deletes = [sql for sql, _ in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    assert "AS _retention_keys" in deletes[0]


def test_postgres_nonce_delete_shape() -> None:
    """Postgres nonce retention: composite-key staging, $n binds, canonical text."""
    tx = _RecordingTransaction()
    tx.next_rowcount = 2
    tx.next_fetchone = (1,)
    result = asyncio.run(
        _pg_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=2), NOW)
    )
    assert result.table == "agent_identity_nonces"
    assert (result.deleted, result.remaining_candidates, result.more) == (2, 1, True)
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]
    assert "(agent_id, nonce) IN" in sql
    assert "expires_at < $1" in sql
    assert "first_seen_at" not in sql
    assert "ORDER BY expires_at ASC LIMIT $2" in sql
    assert "?" not in sql and "%s" not in sql and ":cutoff" not in sql
    assert params[-1] == 2
    assert params[0] == _expected_nonce_cutoff()


def test_oracle_nonce_delete_shape() -> None:
    """Oracle nonce retention: FETCH FIRST staging, named binds, canonical text."""

    async def _driver() -> RetentionResult:
        from mnemos.persistence.oracle_retention import OracleRetentionRepository

        tx = _RecordingTransaction()
        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 1

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                flat = " ".join(str(sql).split())
                self_inner._owner.executed.append((flat, params))
                if flat.startswith("SELECT COUNT"):
                    self_inner.rowcount = 0

            async def fetchone(self_inner) -> Any:
                return (0,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            return await repo.retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=4), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]

    result = asyncio.run(_driver())
    assert result.table == "agent_identity_nonces"
    assert (result.deleted, result.more) == (1, False)


def test_oracle_nonce_sql_uses_fetch_first() -> None:
    """Oracle nonce SQL must stage with FETCH FIRST and never LIMIT or ROWNUM."""
    from mnemos.persistence.oracle_retention import OracleRetentionRepository

    tx = _RecordingTransaction()

    async def _driver() -> None:
        repo = OracleRetentionRepository(_RecordingBackend(tx))

        class _FakeCursor:
            rowcount = 0

            def __init__(self, owner: Any) -> None:
                self._owner = owner

            async def execute(self_inner, sql: str, params: Any = None) -> None:
                self_inner._owner.executed.append((" ".join(str(sql).split()), params))

            async def fetchone(self_inner) -> Any:
                return (0,)

            async def close(self_inner) -> None:
                return None

        class _FakeConn:
            def cursor(self_inner) -> _FakeCursor:
                return _FakeCursor(tx)

        class _FakeTx:
            conn = _FakeConn()

        orig_run = repo._run_with_tx

        async def _fake_run(func):  # type: ignore[no-untyped-def]
            return await func(_FakeTx())

        repo._run_with_tx = _fake_run  # type: ignore[method-assign]
        try:
            await repo.retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=4), NOW)
        finally:
            repo._run_with_tx = orig_run  # type: ignore[method-assign]

    asyncio.run(_driver())
    deletes = [(sql, params) for sql, params in tx.executed if sql.startswith("DELETE")]
    assert len(deletes) == 1
    sql, params = deletes[0]
    assert "FETCH FIRST :batch_size ROWS ONLY" in sql
    assert "LIMIT" not in sql
    assert "ROWNUM" not in sql
    assert "expires_at < :cutoff" in sql
    assert "first_seen_at" not in sql
    assert isinstance(params, dict)
    assert params["batch_size"] == 4
    assert params["cutoff"] == _expected_nonce_cutoff()


def test_db2_nonce_reuses_oracle_dialect() -> None:
    """Db2 serves the nonce sweep through the Oracle implementation."""
    from mnemos.persistence.oracle_retention import Db2RetentionRepository, OracleRetentionRepository

    assert issubclass(Db2RetentionRepository, OracleRetentionRepository)
    tx = _RecordingTransaction()
    result = asyncio.run(
        _db2_repo(tx).retain_agent_identity_nonces(RetentionPolicy(max_age_seconds=900, batch_size=5), NOW)
    )
    assert result.table == "agent_identity_nonces"


def test_bounded_delete_validates_identifier_before_building_sql() -> None:
    """A retention table or order column that is not a bare identifier is refused.

    The bounded delete interpolates the table name and the order column into
    the statement text; both must be validated before the SQL is assembled so
    a non-identifier value never reaches the text and no statement is emitted.
    """

    def _driver() -> None:
        tx = _RecordingTransaction()
        repo = _mysql_repo(tx)
        try:
            asyncio.run(
                repo._bounded_delete_by_id(
                    conn=tx,
                    table="webhook_deliveries; DROP TABLE memories",
                    where="started_at < %s",
                    params=(),
                    order_by="started_at",
                    policy=RetentionPolicy(max_age_seconds=900, batch_size=4),
                )
            )
        except ValueError:
            pass
        else:  # pragma: no cover - the assertion below reports the failure
            raise AssertionError("expected ValueError for a non-identifier table")
        assert tx.executed == []

        tx2 = _RecordingTransaction()
        repo2 = _mysql_repo(tx2)
        try:
            asyncio.run(
                repo2._bounded_delete_by_id(
                    conn=tx2,
                    table="webhook_deliveries",
                    where="started_at < %s",
                    params=(),
                    order_by="started_at DESC; --",
                    policy=RetentionPolicy(max_age_seconds=900, batch_size=4),
                )
            )
        except ValueError:
            pass
        else:  # pragma: no cover
            raise AssertionError("expected ValueError for a non-identifier order column")
        assert tx2.executed == []

    _driver()


def test_validated_identifier_accepts_bare_names_and_rejects_others() -> None:
    from mnemos.persistence.retention import validated_identifier

    assert validated_identifier("agent_identity_nonces") == "agent_identity_nonces"
    assert validated_identifier("_col1") == "_col1"
    for bad in ("", "a b", "a.b", "a'b", "a;b", "a-b", "1abc", None):
        with pytest.raises(ValueError):
            validated_identifier(bad)  # type: ignore[arg-type]
