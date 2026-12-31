"""Federation subsystem tests — wiring, id convention, sync protocol.

Unit tests run without DB. Integration tests require MNEMOS_TEST_DB.
"""

from __future__ import annotations

import os
import sys
import hashlib
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from tests._route_helpers import flatten_routes


@pytest.fixture(autouse=True)
def legacy_transaction_adapter(monkeypatch):
    # These protocol unit tests use pre-journal raw connection adapters.
    from mnemos.persistence import federation_journal

    monkeypatch.setattr(federation_journal, "supports_journal", lambda tx: False)


@pytest.fixture(autouse=True)
def _offsite_feed_scope(monkeypatch):
    """These tests pin the SQL shape of the OFFSITE feed scope.

    The world-read gate applies only when
    MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=0; the default is now the
    trusted-LAN full-corpus scope, so declare the posture explicitly.
    """
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")


sys.path.insert(0, str(Path(__file__).parent.parent))


def _feed_row(memory_id: str, updated: datetime) -> dict:
    return {
        "id": memory_id,
        "content": f"content {memory_id}",
        "category": "facts",
        "subcategory": None,
        "metadata": {"source": "test"},
        "quality_rating": 75,
        "verbatim_content": f"content {memory_id}",
        "owner_id": "owner-1",
        "namespace": "default",
        "permission_mode": 644,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "created": updated,
        "updated": updated,
    }


class _FeedConnection:
    def __init__(self, rows: list[dict]):
        self.rows = sorted(rows, key=lambda r: (r["updated"], r["id"]))
        self.queries: list[str] = []
        self.calls: list[tuple] = []

    async def fetch(self, query: str, *args):
        self.queries.append(query)
        self.calls.append(args)
        limit = args[-1]
        rows = self.rows
        if "m.updated > $1" in query:
            since_updated, since_id = args[0], args[1]
            rows = [
                r
                for r in rows
                if r["updated"] > since_updated or (r["updated"] == since_updated and r["id"] > since_id)
            ]
        return rows[:limit]

    async def fetchrow(self, query: str, *args):
        self.queries.append(query)
        self.calls.append(args)
        rows = self.rows
        if "m.id = $1" in query:
            rows = [r for r in rows if r["id"] == args[0]]
        next_arg = 1
        if "m.namespace = ANY" in query:
            namespaces = args[next_arg]
            next_arg += 1
            rows = [r for r in rows if r["namespace"] in namespaces]
        if "m.category = ANY" in query:
            categories = args[next_arg]
            rows = [r for r in rows if r["category"] in categories]
        return rows[0] if rows else None


class _FeedAcquire:
    def __init__(self, conn: _FeedConnection):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FeedPool:
    def __init__(self, rows: list[dict]):
        self.conn = _FeedConnection(rows)

    def acquire(self):
        return _FeedAcquire(self.conn)


class _NoopRawTx:
    async def commit(self):
        return None

    async def rollback(self):
        return None


@pytest.mark.asyncio
async def test_sync_peer_records_feed_failure_then_raises(monkeypatch):
    from mnemos._version import __version__
    from mnemos.domain import federation

    signature = ".".join(__version__.split(".")[:2])

    class Repo:
        def __init__(self):
            self.finished = None
            self.recorded_error = None
            self.recorded_failures = None
            self.unreachable_reason = None

        async def get_sync_peer(self, tx, peer_id):
            return {
                "name": "peer-a",
                "enabled": True,
                "last_sync_cursor": None,
                "base_url": "https://peer.example",
                "auth_token": "token",
                "namespace_filter": None,
                "category_filter": None,
                "compat_mode": "strict",
                "copy_embeddings": False,
            }

        async def update_peer_schema_check(self, tx, peer_id, peer_version, embed_model=None, embed_dim=None):
            return None

        async def create_sync_log(self, tx, peer_id, cursor_before):
            return "log-1"

        async def finish_sync_log(self, tx, **kwargs):
            self.finished = kwargs

        async def record_sync_error(self, tx, peer_id, error):
            self.recorded_error = error

        async def record_consecutive_failures(self, tx, peer_id, value):
            # M12 item 1: a failed pass bumps the peer's failure counter.
            self.recorded_failures = value

        async def record_unreachable_peer(self, tx, peer_id, *, reason):
            # Sleeping-peer runtime: an unreachable pass lands here instead.
            self.unreachable_reason = reason

    class Backend:
        def __init__(self):
            self.federation = Repo()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def schema_ok(*args, **kwargs):
        return {
            "ok": True,
            "mnemos_version": __version__,
            "schema_signature": signature,
            "migrations_fingerprint": None,
        }

    async def pull_fails(*args, **kwargs):
        # A peer that ANSWERED and then broke protocol: a real fault, not an
        # unreachable peer. The sleeping-peer path is covered by
        # test_sync_peer_unreachable_peer_is_not_a_fault.
        raise RuntimeError("feed returned a malformed page")

    class _FeedClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(*args, **kwargs):
        return _FeedClient(), object()

    backend = Backend()
    monkeypatch.setattr(federation, "_local_migrations_fingerprint", lambda: "")
    monkeypatch.setattr(federation, "_check_peer_schema", schema_ok)
    monkeypatch.setattr(federation, "make_safe_client", safe_client)
    monkeypatch.setattr(federation, "_pull_batch", pull_fails)

    with pytest.raises(federation.FederationSyncError, match="malformed page"):
        await federation.sync_peer(backend, "peer-1")

    assert backend.federation.finished["error"] == "RuntimeError: feed returned a malformed page"
    assert backend.federation.recorded_error == "RuntimeError: feed returned a malformed page"
    # A real fault still bumps the streak and never touches the reachability
    # sample — the two paths are kept apart on purpose.
    assert backend.federation.recorded_failures == 1
    assert backend.federation.unreachable_reason is None


@pytest.mark.asyncio
async def test_sync_peer_unreachable_peer_is_not_a_fault(monkeypatch):
    """A peer that never answered is recorded as unreachable, not as a fault.

    Sleeping-peer runtime (docs/federation-sleeping-peers.md): no failure
    streak, no ``last_error``, no raise, and no wake packet. The manual
    trigger route asks for the raise; the background worker does not.
    """
    from mnemos._version import __version__
    from mnemos.domain import federation

    signature = ".".join(__version__.split(".")[:2])

    class Repo:
        def __init__(self):
            self.finished = None
            self.recorded_error = None
            self.recorded_failures = None
            self.unreachable_reason = None

        async def get_sync_peer(self, tx, peer_id):
            return {
                "name": "sleepy",
                "enabled": True,
                "last_sync_cursor": None,
                "base_url": "https://peer.example",
                "auth_token": "token",
                "namespace_filter": None,
                "category_filter": None,
                "compat_mode": "strict",
                "copy_embeddings": False,
                "power_managed": True,
            }

        async def update_peer_schema_check(self, tx, peer_id, peer_version, embed_model=None, embed_dim=None):
            return None

        async def create_sync_log(self, tx, peer_id, cursor_before):
            return "log-1"

        async def finish_sync_log(self, tx, **kwargs):
            self.finished = kwargs

        async def record_sync_error(self, tx, peer_id, error):
            self.recorded_error = error

        async def record_consecutive_failures(self, tx, peer_id, value):
            self.recorded_failures = value

        async def record_unreachable_peer(self, tx, peer_id, *, reason):
            self.unreachable_reason = reason

        async def list_peers(self, tx):
            return []

    class Backend:
        def __init__(self):
            self.federation = Repo()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def schema_ok(*args, **kwargs):
        return {
            "ok": True,
            "mnemos_version": __version__,
            "schema_signature": signature,
            "migrations_fingerprint": None,
        }

    async def pull_fails(*args, **kwargs):
        raise ConnectionRefusedError("feed connect refused")

    class _FeedClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(*args, **kwargs):
        return _FeedClient(), object()

    backend = Backend()
    monkeypatch.setattr(federation, "_local_migrations_fingerprint", lambda: "")
    monkeypatch.setattr(federation, "_check_peer_schema", schema_ok)
    monkeypatch.setattr(federation, "make_safe_client", safe_client)
    monkeypatch.setattr(federation, "_pull_batch", pull_fails)

    # The background worker's setting: the pass returns, it does not raise.
    assert await federation.sync_peer(backend, "peer-1") == (0, 0, 0)

    repo = backend.federation
    # The pass is still auditable — the sync-log row carries the reason...
    assert repo.finished["error"] == "unreachable: ConnectionRefusedError: feed connect refused"
    # ...but the peer's fault surface is untouched.
    assert repo.unreachable_reason == "ConnectionRefusedError: feed connect refused"
    assert repo.recorded_error is None
    assert repo.recorded_failures is None


@pytest.mark.asyncio
async def test_sync_peer_unreachable_raises_when_asked(monkeypatch):
    """The manual trigger route still hears about a peer that did not answer."""
    from mnemos._version import __version__
    from mnemos.domain import federation

    signature = ".".join(__version__.split(".")[:2])

    class Repo:
        async def get_sync_peer(self, tx, peer_id):
            return {
                "name": "sleepy",
                "enabled": True,
                "last_sync_cursor": None,
                "base_url": "https://peer.example",
                "auth_token": "token",
                "namespace_filter": None,
                "category_filter": None,
                "compat_mode": "strict",
                "copy_embeddings": False,
            }

        async def update_peer_schema_check(self, tx, peer_id, peer_version, embed_model=None, embed_dim=None):
            return None

        async def create_sync_log(self, tx, peer_id, cursor_before):
            return "log-1"

        async def finish_sync_log(self, tx, **kwargs):
            return None

        async def record_sync_error(self, tx, peer_id, error):
            return None

        async def record_consecutive_failures(self, tx, peer_id, value):
            return None

        async def record_unreachable_peer(self, tx, peer_id, *, reason):
            return None

        async def list_peers(self, tx):
            return []

    class Backend:
        def __init__(self):
            self.federation = Repo()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def schema_ok(*args, **kwargs):
        return {
            "ok": True,
            "mnemos_version": __version__,
            "schema_signature": signature,
            "migrations_fingerprint": None,
        }

    async def pull_fails(*args, **kwargs):
        raise ConnectionRefusedError("feed connect refused")

    class _FeedClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

    async def safe_client(*args, **kwargs):
        return _FeedClient(), object()

    backend = Backend()
    monkeypatch.setattr(federation, "_local_migrations_fingerprint", lambda: "")
    monkeypatch.setattr(federation, "_check_peer_schema", schema_ok)
    monkeypatch.setattr(federation, "make_safe_client", safe_client)
    monkeypatch.setattr(federation, "_pull_batch", pull_fails)

    with pytest.raises(federation.FederationPeerUnreachable, match="feed connect refused"):
        await federation.sync_peer(backend, "peer-1", raise_on_unreachable=True)


class _FeedBackend:
    def __init__(self, pool: _FeedPool):
        from mnemos.persistence.postgres import PostgresFederationRepository

        self.pool = pool
        self.federation = PostgresFederationRepository()
        # This fake connection models the v1 SQL contract; journal behavior is
        # exercised against real engines in test_federation_journal.py.
        self.federation.feed_query = self.federation._legacy_feed_query
        self.federation.get_feed_memory = self.federation._legacy_get_feed_memory

    @asynccontextmanager
    async def transactional(self):
        from mnemos.persistence.postgres import PostgresTransaction

        yield PostgresTransaction(self.pool.conn, _NoopRawTx())


def _install_feed_backend(monkeypatch, pool: _FeedPool) -> None:
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_pool", pool)
    monkeypatch.setattr(lc, "_persistence_backend", _FeedBackend(pool))


# ── Module wiring ────────────────────────────────────────────────────────────


class TestFederationWiring:
    def test_federation_module_imports(self):
        from mnemos.domain import federation

        for name in (
            "sync_peer",
            "federation_worker_loop",
            "FEDERATION_ID_PREFIX",
            "FEDERATION_BATCH_LIMIT",
        ):
            assert hasattr(federation, name), f"mnemos.domain.federation missing: {name}"

    def test_migration_fingerprint_includes_nested_backend_migrations(self, monkeypatch):
        from mnemos.domain import federation

        db_dir = Path(federation.__file__).resolve().parents[2] / "mnemos" / "db_migrations"
        expected = hashlib.sha256()
        for path in sorted(db_dir.rglob("*.sql"), key=lambda item: item.relative_to(db_dir).as_posix()):
            expected.update(path.relative_to(db_dir).as_posix().encode())
            expected.update(b"\0")
            expected.update(path.read_bytes())
            expected.update(b"\0\0")
        monkeypatch.setattr(federation, "_MIGRATIONS_FINGERPRINT_CACHE", None)

        assert federation._local_migrations_fingerprint() == expected.hexdigest()[:16]

    def test_federation_handler_router(self):
        from mnemos.api.routes import federation as handler

        assert hasattr(handler, "router")
        assert handler.router.prefix == "/v1/federation"

    def test_federation_models(self):
        from mnemos.domain.models import (
            FederationPeerCreateRequest,
        )

        req = FederationPeerCreateRequest(
            name="peer-alpha",
            base_url="https://alpha.example.com",
            auth_token="x" * 40,
        )
        assert req.sync_interval_secs == 300

    def test_federation_peer_name_accepts_valid_shapes(self):
        """#167: lowercase alnum + dash, 3-64 chars, leading letter."""
        from mnemos.domain.models import FederationPeerCreateRequest

        for valid in ("abc", "peer-1", "alpha-beta", "p123", "a" * 64):
            req = FederationPeerCreateRequest(
                name=valid,
                base_url="https://example.com",
                auth_token="x" * 40,
            )
            assert req.name == valid

    def test_compat_mode_accepts_strict_and_permissive(self):
        """#168: Literal["strict", "permissive"] accepts both values."""
        from mnemos.domain.models import FederationPeerCreateRequest

        for mode in ("strict", "permissive"):
            req = FederationPeerCreateRequest(
                name="peer-alpha",
                base_url="https://example.com",
                auth_token="x" * 40,
                compat_mode=mode,
            )
            assert req.compat_mode == mode

    def test_compat_mode_rejects_invalid_values(self):
        """#168: Literal type rejects everything outside the enum."""
        import pytest
        from pydantic import ValidationError
        from mnemos.domain.models import FederationPeerCreateRequest

        for invalid in ("loose", "STRICT", "permissive ", "", "off"):
            with pytest.raises(ValidationError):
                FederationPeerCreateRequest(
                    name="peer-alpha",
                    base_url="https://example.com",
                    auth_token="x" * 40,
                    compat_mode=invalid,
                )

    def test_compat_mode_update_accepts_none(self):
        """#168: update model has Optional[Literal[...]] so omitting
        the field is valid."""
        from mnemos.domain.models import FederationPeerUpdateRequest

        req = FederationPeerUpdateRequest()
        assert req.compat_mode is None

        req = FederationPeerUpdateRequest(compat_mode="permissive")
        assert req.compat_mode == "permissive"

    def test_compat_mode_update_rejects_invalid_values(self):
        """#168: same Literal tightening applies to the update path."""
        import pytest
        from pydantic import ValidationError
        from mnemos.domain.models import FederationPeerUpdateRequest

        with pytest.raises(ValidationError):
            FederationPeerUpdateRequest(compat_mode="loose")

    def test_federation_peer_name_rejects_invalid_shapes(self):
        """#167: enforce the constraint the description claims —
        previously the field was unconstrained, so weird names like
        peer\\nINJECTED-LOG slipped through."""
        import pytest
        from pydantic import ValidationError
        from mnemos.domain.models import FederationPeerCreateRequest

        invalid_cases = [
            "ab",  # too short (< 3)
            "a" * 65,  # too long (> 64)
            "Peer-Alpha",  # uppercase
            "peer_alpha",  # underscore not allowed
            "peer.alpha",  # period not allowed
            "peer alpha",  # whitespace
            "peer\nalpha",  # newline (log-injection shape)
            "peer\x00",  # null byte
            "1peer",  # leading digit
            "-peer",  # leading dash
            "peer/alpha",  # slash
            "メモ",  # non-ASCII
            "",  # empty
        ]
        for invalid in invalid_cases:
            with pytest.raises(ValidationError):
                FederationPeerCreateRequest(
                    name=invalid,
                    base_url="https://example.com",
                    auth_token="x" * 40,
                )

    def test_router_registered_in_app(self):
        import mnemos.api.main as api_server

        paths = {r.path for r in flatten_routes(api_server.app.routes)}
        fed_paths = [p for p in paths if p.startswith("/v1/federation")]
        # peers CRUD (5) + sync (1) + log (1) + status (1) + feed (1) = 9 at minimum
        assert len(fed_paths) >= 5, f"expected federation routes, got: {fed_paths}"

    def test_feed_route_exists(self):
        import mnemos.api.main as api_server

        paths = {r.path for r in flatten_routes(api_server.app.routes)}
        assert "/v1/federation/feed" in paths

    def test_memory_route_exists(self):
        import mnemos.api.main as api_server

        paths = {r.path for r in flatten_routes(api_server.app.routes)}
        assert "/v1/federation/memory/{memory_id}" in paths


# ── Identifier convention ────────────────────────────────────────────────────


class TestFederationIdConvention:
    def test_prefix_constant(self):
        from mnemos.domain.federation import FEDERATION_ID_PREFIX

        assert FEDERATION_ID_PREFIX == "fed:"

    def test_local_id_format_example(self):
        # Docs promise: fed:{peer_name}:{remote_id}
        from mnemos.domain.federation import FEDERATION_ID_PREFIX

        peer = "alpha"
        remote_id = "mem_abc123"
        local = f"{FEDERATION_ID_PREFIX}{peer}:{remote_id}"
        assert local == "fed:alpha:mem_abc123"


# ── Feed cursor stability ───────────────────────────────────────────────────


class TestFederationFeedCursor:
    @pytest.mark.asyncio
    async def test_same_timestamp_tie_pages_without_losing_rows(self, monkeypatch):
        from mnemos.api.routes import federation as handler
        from mnemos.domain import federation as fed

        updated = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        rows = [
            _feed_row("00000000-0000-0000-0000-000000000001", updated),
            _feed_row("00000000-0000-0000-0000-000000000002", updated),
            _feed_row("00000000-0000-0000-0000-000000000003", updated),
        ]
        pool = _FeedPool(rows)
        _install_feed_backend(monkeypatch, pool)

        first = await handler.federation_feed(None, None, since=None, namespace=None, category=None, limit=2)
        assert [m.id for m in first.memories] == [rows[0]["id"], rows[1]["id"]]
        assert first.has_more is True
        first_cursor = fed._decode_feed_cursor(first.next_cursor)
        assert first_cursor.updated == updated.replace(tzinfo=timezone.utc)
        assert first_cursor.memory_id == rows[1]["id"]

        second = await handler.federation_feed(
            None, None, since=first.next_cursor, namespace=None, category=None, limit=2
        )
        assert [m.id for m in second.memories] == [rows[2]["id"]]
        assert second.has_more is False

    @pytest.mark.asyncio
    async def test_cross_timestamp_paging_advances_with_compound_cursor(self, monkeypatch):
        from mnemos.api.routes import federation as handler

        t0 = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(seconds=1)
        rows = [
            _feed_row("00000000-0000-0000-0000-000000000001", t0),
            _feed_row("00000000-0000-0000-0000-000000000002", t1),
            _feed_row("00000000-0000-0000-0000-000000000003", t1),
        ]
        pool = _FeedPool(rows)
        _install_feed_backend(monkeypatch, pool)

        first = await handler.federation_feed(None, None, since=None, namespace=None, category=None, limit=2)
        second = await handler.federation_feed(
            None, None, since=first.next_cursor, namespace=None, category=None, limit=2
        )

        assert [m.id for m in first.memories + second.memories] == [r["id"] for r in rows]
        assert second.has_more is False

    @pytest.mark.asyncio
    async def test_empty_feed_keeps_cursor_unchanged(self, monkeypatch):
        from mnemos.api.routes import federation as handler
        from mnemos.domain import federation as fed

        updated = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        cursor = fed._encode_feed_cursor(
            updated,
            "00000000-0000-0000-0000-000000000009",
        )
        pool = _FeedPool(
            [
                _feed_row("00000000-0000-0000-0000-000000000001", updated),
            ]
        )
        _install_feed_backend(monkeypatch, pool)

        response = await handler.federation_feed(None, None, since=cursor, namespace=None, category=None, limit=10)

        assert response.memories == []
        assert response.next_cursor == cursor
        assert response.has_more is False

    @pytest.mark.asyncio
    async def test_malformed_cursor_returns_bad_request(self, monkeypatch):
        from fastapi import HTTPException

        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        rows = [
            _feed_row("aaa-low", updated),
            _feed_row("memabc", updated),
            _feed_row("zzz-high", updated),
        ]
        pool = _FeedPool(rows)
        _install_feed_backend(monkeypatch, pool)

        with pytest.raises(HTTPException) as exc:
            await handler.federation_feed(
                None,
                None,
                since="2026-04-27T12:00:00Z",
                namespace=None,
                category=None,
                limit=10,
            )

        assert exc.value.status_code == 400
        assert exc.value.detail == "invalid federation cursor"
        assert pool.conn.calls == []

    @pytest.mark.asyncio
    async def test_empty_malformed_cursor_response_returns_bad_request(self, monkeypatch):
        from fastapi import HTTPException

        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc)
        pool = _FeedPool(
            [
                _feed_row("before-boundary", updated - timedelta(seconds=1)),
            ]
        )
        _install_feed_backend(monkeypatch, pool)

        with pytest.raises(HTTPException) as exc:
            await handler.federation_feed(
                None,
                None,
                since="2026-04-27T12:00:00Z",
                namespace=None,
                category=None,
                limit=10,
            )

        assert exc.value.status_code == 400
        assert exc.value.detail == "invalid federation cursor"
        assert pool.conn.calls == []

    @pytest.mark.asyncio
    async def test_feed_sql_uses_updated_id_tie_breaker(self, monkeypatch):
        from mnemos.api.routes import federation as handler
        from mnemos.domain import federation as fed

        pool = _FeedPool([])
        _install_feed_backend(monkeypatch, pool)
        cursor = fed._encode_feed_cursor(
            datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc),
            "memabc",
        )

        await handler.federation_feed(
            None,
            None,
            since=cursor,
            namespace=None,
            category=None,
            limit=10,
        )

        sql = " ".join(pool.conn.queries[-1].split())
        assert "(m.updated > $1 OR (m.updated = $1 AND m.id > $2))" in sql
        assert "(m.consolidated_at > $1 OR (m.consolidated_at = $1 AND m.id > $2))" in sql
        assert "ORDER BY updated ASC, id ASC" in sql


class TestFederationMemoryEndpoint:
    @pytest.mark.asyncio
    async def test_returns_visible_memory_by_id(self, monkeypatch):
        from mnemos.api.routes import federation as handler

        row = _feed_row("mem_visible", datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc))
        row["namespace"] = "shared"
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        response = await handler.federation_memory(
            "mem_visible",
            None,
            namespace="shared",
            category=None,
        )

        assert response.id == "mem_visible"
        assert response.content == "content mem_visible"
        sql = " ".join(pool.conn.queries[-1].split())
        assert "m.federation_source IS NULL" in sql
        assert "(m.permission_mode % 10) >= 4" in sql
        assert "m.id = $1" in sql
        assert "m.namespace = ANY($2)" in sql

    @pytest.mark.asyncio
    async def test_returns_404_when_memory_filtered_out(self, monkeypatch):
        from fastapi import HTTPException

        from mnemos.api.routes import federation as handler

        row = _feed_row("mem_hidden", datetime(2026, 4, 27, 12, 0, 0, tzinfo=timezone.utc))
        row["namespace"] = "private"
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        with pytest.raises(HTTPException) as exc:
            await handler.federation_memory(
                "mem_hidden",
                None,
                namespace="shared",
                category=None,
            )

        assert exc.value.status_code == 404


# ── Peer name validation (format checked at DB layer) ────────────────────────


class TestPeerNameFormat:
    """The DB CHECK constraint enforces format. Here we just document it."""

    def test_valid_peer_names(self):
        import re

        pat = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}[a-z0-9]$")
        for name in ("alpha", "peer-alpha", "peer-1", "a1"):
            assert pat.match(name), f"expected {name} valid"

    def test_invalid_peer_names(self):
        import re

        pat = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}[a-z0-9]$")
        for name in ("A", "peer_alpha", "peer.alpha", "-alpha", "alpha-", "x"):
            assert not pat.match(name), f"expected {name} invalid"


# ── Integration ──────────────────────────────────────────────────────────────


@pytest.mark.integration
@pytest.mark.skipif(
    "MNEMOS_TEST_DB" not in os.environ,
    reason="set MNEMOS_TEST_DB=postgres://... to run integration tests",
)
class TestFederationIntegration:
    @pytest.mark.asyncio
    async def test_peer_crud(self):
        import asyncpg

        conn = await asyncpg.connect(os.environ["MNEMOS_TEST_DB"])
        try:
            row = await conn.fetchrow(
                """
                INSERT INTO federation_peers (name, base_url, auth_token)
                VALUES ($1, $2, $3)
                RETURNING id, name, enabled, total_pulled
                """,
                "peer-test",
                "https://test.example.invalid",
                "token",
            )
            assert row["name"] == "peer-test"
            assert row["enabled"] is True
            assert row["total_pulled"] == 0
            await conn.execute("DELETE FROM federation_peers WHERE id = $1", row["id"])
        finally:
            await conn.close()

    @pytest.mark.asyncio
    async def test_memories_federation_source_column_exists(self):
        import asyncpg

        conn = await asyncpg.connect(os.environ["MNEMOS_TEST_DB"])
        try:
            row = await conn.fetchrow(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'memories' AND column_name = 'federation_source'
                """
            )
            assert row is not None, "migration not applied"
        finally:
            await conn.close()


class TestStoreMemoriesConcurrency:
    """v4.2.0a8 round-3: codex Finding 1 — concurrent INSERT race.

    Two federation consumers can deliver the same created event during
    the partial-fleet rollout window (legacy durable + queue-mode
    durable both alive). Pre-fix, both would pass the SELECT, both
    attempt INSERT, and the loser would raise UniqueViolationError
    out of _store_memories — leaving the message unacked and forcing
    JetStream to redeliver indefinitely.

    Post-fix, the loser catches UniqueViolationError, re-fetches
    existing, and falls through to the update-when-newer branch.
    """

    @pytest.mark.asyncio
    async def test_primary_key_conflict_on_insert_falls_through_cleanly(self):
        from mnemos.domain.federation import _store_memories
        from mnemos.persistence.postgres import PostgresFederationRepository, PostgresTransaction

        # Hand-rolled fake connection that simulates the race:
        #   - SELECT returns None (row not present at start of handler)
        #   - INSERT raises UniqueViolationError (other consumer won)
        #   - Re-fetch SELECT returns existing row with older
        #     federation_remote_updated
        #   - UPDATE succeeds (we're newer)
        executes: list[tuple] = []
        fetchrows: list[tuple] = []
        # The marker probe selects deleted_at on every backend (F-2), so the
        # fake row carries it: the replica here is live, not deleted.
        select_results = [
            {
                "id": "fed:bus-host:mem_race",
                "federation_source": "bus-host",
                "federation_remote_updated": datetime(2026, 5, 1, tzinfo=timezone.utc),
                "deleted_at": None,
            },  # post-conflict refetch
        ]

        class _FakeConn:
            async def fetch(self, sql, *args):
                # Batched initial check: no row exists yet.
                fetchrows.append((sql, args))
                return []

            async def fetchrow(self, sql, *args):
                fetchrows.append((sql, args))
                return select_results.pop(0)

            async def execute(self, sql, *args):
                executes.append((sql, args))
                if sql.strip().startswith("INSERT"):
                    assert "ON CONFLICT (id) DO NOTHING" in sql
                    return "INSERT 0 0"
                return "UPDATE 1"

        # Real feed rows ship ISO strings; _feed_row uses datetime
        # objects for the feed-pagination tests. Build a payload that
        # matches the on-the-wire format _store_memories actually parses.
        feed = [
            {
                "id": "mem_race",
                "content": "content mem_race",
                "category": "facts",
                "verbatim_content": "content mem_race",
                "namespace": "default",
                "metadata": {"source": "test"},
                "quality_rating": 75,
                "updated": "2026-05-01T01:00:00Z",
                "created": "2026-05-01T01:00:00Z",
            }
        ]

        tx = PostgresTransaction(_FakeConn(), _NoopRawTx())
        new_n, upd_n = await _store_memories(PostgresFederationRepository(), tx, "bus-host", feed)

        assert new_n == 0, "INSERT lost the race; no row counted as new"
        assert upd_n == 1, "post-conflict refetch + update-when-newer must apply"
        # First execute call was the INSERT that raised; second was the UPDATE.
        assert len(executes) == 2
        assert executes[0][0].strip().startswith("INSERT")
        assert executes[1][0].strip().startswith("UPDATE")
        assert len(fetchrows) == 2  # initial check + post-conflict refetch

    @pytest.mark.asyncio
    async def test_stale_update_loses_race_via_where_clause(self):
        """v4.2.0a8 round-4: codex Finding 4 — the UPDATE itself must
        be atomic against concurrent delivery.

        Scenario: two consumers see baseline T0 in their initial
        SELECT. Consumer A has remote_updated=T2 (newer), Consumer B
        has remote_updated=T1 (newer than T0 but older than T2).
        Both pass the Python-side freshness check on the snapshot
        they read. A commits first (row → T2). B commits second.
        Without a WHERE-clause guard B's UPDATE rolls the row back
        to T1.

        Post-fix the UPDATE includes
        ``AND (federation_remote_updated IS NULL OR
                federation_remote_updated < $9::timestamptz)``
        which means B's UPDATE matches 0 rows once A has committed.
        upd_n is NOT incremented.
        """
        from mnemos.domain.federation import _store_memories
        from mnemos.persistence.postgres import PostgresFederationRepository, PostgresTransaction

        execute_calls: list[tuple] = []

        class _FakeConn:
            async def fetch(self, sql, *args):
                return [
                    {
                        "id": "fed:bus-host:mem_race",
                        "federation_source": "bus-host",
                        "federation_remote_updated": datetime(2026, 5, 1, 0, 0, 0, tzinfo=timezone.utc),
                        "deleted_at": None,
                    }
                ]

            async def fetchrow(self, sql, *args):
                # Existing row: T0 baseline (older than both A and B).
                # ``deleted_at`` is part of the marker contract (F-2).
                return {
                    "id": "fed:bus-host:mem_race",
                    "federation_source": "bus-host",
                    "federation_remote_updated": datetime(2026, 5, 1, 0, 0, 0, tzinfo=timezone.utc),
                    "deleted_at": None,
                }

            async def execute(self, sql, *args):
                execute_calls.append((sql, args))
                # Simulate that consumer A committed first: B's UPDATE
                # WHERE clause matches 0 rows now.
                return "UPDATE 0"

        # Consumer B with the OLDER remote_updated (T1).
        feed = [
            {
                "id": "mem_race",
                "content": "stale content",
                "category": "facts",
                "verbatim_content": "stale content",
                "namespace": "default",
                "metadata": {"source": "B"},
                "quality_rating": 75,
                "updated": "2026-05-01T01:00:00Z",  # T1
                "created": "2026-05-01T01:00:00Z",
            }
        ]

        tx = PostgresTransaction(_FakeConn(), _NoopRawTx())
        new_n, upd_n = await _store_memories(PostgresFederationRepository(), tx, "bus-host", feed)

        assert new_n == 0
        assert upd_n == 0, (
            "stale UPDATE must NOT be counted: WHERE-clause filter "
            "fired (UPDATE 0) because the concurrent newer event "
            "already committed; counting upd_n=1 would falsely claim "
            "we applied a delta we did not"
        )
        # Verify the WHERE clause is in the SQL — defense against
        # someone refactoring the guard out without realizing this
        # invariant.
        assert len(execute_calls) == 1
        update_sql = execute_calls[0][0]
        assert (
            "federation_remote_updated < $9::timestamptz" in update_sql
        ), "the UPDATE must carry a freshness WHERE-clause guard"


class TestFederationFeedPreferCompressed:
    """v4.2.0a14 round-2: codex round-10 finding — prefer_compressed
    must REPLACE the raw payload, not add to it. Pre-round-2 the
    branch only appended ``compressed_content`` as an extra field
    while still selecting raw m.content + m.verbatim_content, so an
    opt-in peer received BOTH (wire bytes UP, not down).

    These tests pin the post-fix shape:
      * prefer_compressed=true + variant present → content carries
        the compressed text; compressed_content non-None;
        verbatim_content NULL.
      * prefer_compressed=true + variant absent → content is raw;
        compressed_content None; verbatim_content present.
      * prefer_compressed=false (default) → unchanged behavior.
    """

    @pytest.mark.asyncio
    async def test_compressed_branch_replaces_raw_content(self, monkeypatch):
        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 5, 1, 0, 0, 0)
        # Simulate the LEFT JOIN result: a row that has a compressed
        # variant. The handler's SQL uses COALESCE so the row's
        # ``content`` comes back as the compressed text + the
        # separate compressed_content field also populated.
        row = _feed_row("00000000-0000-0000-0000-000000000010", updated)
        row["content"] = "<<COMPRESSED PAYLOAD>>"  # COALESCE result
        row["compressed_content"] = "<<COMPRESSED PAYLOAD>>"
        row["verbatim_content"] = None  # CASE WHEN NULLed it
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        resp = await handler.federation_feed(
            None,
            None,
            since=None,
            namespace=None,
            category=None,
            limit=10,
            prefer_compressed=True,
        )

        # SQL shape verification: handler must have built a
        # CASE-WHEN byte-gate query against the LEFT JOIN. Pre-
        # round-2 the gate was a plain COALESCE; codex round-11
        # tightened it to a per-row octet_length comparison so
        # the prefer_compressed path can never produce LARGER
        # payloads than the legacy raw path.
        seen = pool.conn.queries[-1]
        assert "LEFT JOIN memory_compressed_variants" in seen
        # Round-12 byte gate: 2× variant length must be strictly
        # less than content + verbatim. The double accounts for
        # the variant being emitted twice (content + compressed_
        # content); the COALESCE handles NULL/empty verbatim rows.
        assert (
            "2 * octet_length(to_json(v.compressed_content)::text)" in seen
        ), f"prefer_compressed gate must double the variant byte count to reflect dual emission; got SQL: {seen[:400]}"
        assert (
            "COALESCE(octet_length(to_json(m.verbatim_content)::text), 0)" in seen
        ), f"gate must COALESCE-with-0 verbatim length so NULL/empty rows don't slip through; got SQL: {seen[:400]}"

        # Wire shape verification: the MemoryItem should carry the
        # compressed payload as its content + compressed_content
        # populated + verbatim_content None.
        assert len(resp.memories) == 1
        m = resp.memories[0]
        assert m.content == "<<COMPRESSED PAYLOAD>>"
        assert m.compressed_content == "<<COMPRESSED PAYLOAD>>"
        assert m.verbatim_content is None

    @pytest.mark.asyncio
    async def test_compressed_branch_falls_through_when_no_variant(self, monkeypatch):
        """When prefer_compressed=true but the LEFT JOIN finds no
        variant for a row, the COALESCE picks raw m.content and
        compressed_content stays None. Operators get the fallback
        behavior they'd see with prefer_compressed=false."""
        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 5, 1, 0, 0, 0)
        row = _feed_row("00000000-0000-0000-0000-000000000011", updated)
        # COALESCE picks raw, NULL on the v.* side
        row["compressed_content"] = None
        # verbatim_content stays present because CASE picks the raw
        # value when v.compressed_content IS NULL.
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        resp = await handler.federation_feed(
            None,
            None,
            since=None,
            namespace=None,
            category=None,
            limit=10,
            prefer_compressed=True,
        )

        m = resp.memories[0]
        assert m.content == row["content"]  # raw
        assert m.compressed_content is None
        assert m.verbatim_content == row["verbatim_content"]

    @pytest.mark.asyncio
    async def test_byte_gate_predicate_in_sql(self, monkeypatch):
        """Codex round-11/12 audit: the prefer_compressed branch
        must guarantee wire bytes never go UP. Pin the SQL CASE
        predicate so a future refactor can't drop the gate.

        Round-12 strengthening: the gate accounts for the variant
        being EMITTED TWICE (once as content, once as
        compressed_content). The legacy emitted bytes are
        ``content + COALESCE(verbatim_content, 0)``, so the
        predicate is
        ``2*octet_length(variant) < octet_length(content)
          + COALESCE(octet_length(verbatim_content), 0)``.
        Without the doubling + COALESCE, rows with NULL/empty
        verbatim_content + a 0.5+ compression ratio would have
        slipped through and grown the payload.
        """
        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 5, 1, 0, 0, 0)
        row = _feed_row("00000000-0000-0000-0000-000000000020", updated)
        row["compressed_content"] = "<<COMPRESSED>>"
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        await handler.federation_feed(
            None,
            None,
            since=None,
            namespace=None,
            category=None,
            limit=10,
            prefer_compressed=True,
        )

        seen = pool.conn.queries[-1]
        # Doubling + COALESCE-with-0 are the round-12 hardening:
        # account for the variant emitted twice + handle NULL or
        # empty verbatim_content rows.
        assert "2 * octet_length(to_json(v.compressed_content)::text)" in seen, (
            "prefer_compressed gate must DOUBLE the variant's byte "
            "count to reflect that it is emitted twice (content + "
            f"compressed_content). Got SQL:\n{seen[:600]}"
        )
        assert "COALESCE(octet_length(to_json(m.verbatim_content)::text), 0)" in seen, (
            "gate must COALESCE-with-0 the verbatim_content length "
            "so NULL/empty-verbatim rows don't slip through with a "
            f"medium-ratio variant. Got SQL:\n{seen[:600]}"
        )
        # And the predicate must be applied to all three fields
        # (content / compressed_content / verbatim_content) so a
        # variant that fails the gate falls through consistently
        # across the row.
        assert seen.count("v.compressed_content IS NOT NULL") >= 3, (
            "byte gate must wrap content + compressed_content + "
            "verbatim_content so the row stays consistent when the "
            "variant is rejected"
        )

    @pytest.mark.asyncio
    async def test_default_off_preserves_legacy_shape(self, monkeypatch):
        """prefer_compressed=False (default) must produce identical
        SQL + MemoryItem shape to v4.2.0a13 — no LEFT JOIN, no
        COALESCE, raw content + verbatim_content + compressed_content
        as None."""
        from mnemos.api.routes import federation as handler

        updated = datetime(2026, 5, 1, 0, 0, 0)
        row = _feed_row("00000000-0000-0000-0000-000000000012", updated)
        pool = _FeedPool([row])
        _install_feed_backend(monkeypatch, pool)

        # Explicit False — the function signature uses
        # ``prefer_compressed: bool = Query(False, ...)`` and a
        # direct call without the kwarg passes the Query MARKER
        # object (truthy), not False. Other test sites in this
        # module hit the same convention by passing all params
        # explicitly.
        resp = await handler.federation_feed(
            None,
            None,
            since=None,
            namespace=None,
            category=None,
            limit=10,
            prefer_compressed=False,
        )

        seen = pool.conn.queries[-1]
        assert (
            "LEFT JOIN memory_compressed_variants" not in seen
        ), "default branch must NOT join memory_compressed_variants"
        assert "COALESCE(v.compressed_content" not in seen
        m = resp.memories[0]
        assert m.compressed_content is None
