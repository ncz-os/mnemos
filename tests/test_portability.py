"""MPF /v1/export and /v1/import contract tests (v3.2).

Direct-handler tests with a mocked asyncpg connection. Verifies:

  * Export is scoped to the caller's owner_id + namespace for non-root.
  * Root can target any owner/namespace via query params.
  * Non-root passing cross-owner/ns query params -> 403 (explicit
    rejection, not silent narrowing).
  * Envelope shape matches MPF v0.1: mpf_version, records[] with
    kind='memory', payload_version='mnemos-3.1'.
  * Import stamps the caller's owner_id + namespace on every record
    by default (non-root can't smuggle other owners' rows in).
  * Root with preserve_owner=true honors envelope's owner/namespace.
  * Non-root with preserve_owner=true -> 403.
  * Unknown record kinds counted under unsupported_kinds and skipped.
  * Payload-version mismatch counted as skipped with an error.
  * Empty content counted as failed.
  * Envelope mpf_version mismatch -> 415.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.api.routes import portability
from mnemos.domain.portability.concept_ids import described_concept, recorded_memory_id


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


@pytest.fixture(autouse=True)
def available_deletion_scope(monkeypatch):
    from mnemos.persistence import worker_lifecycle
    from tests._charon_fake_backend import ConnBackedBackend

    original_lookup = worker_lifecycle.active_deletion_for_scope

    async def lookup(backend, **kwargs):
        if isinstance(backend, ConnBackedBackend):
            return None
        return await original_lookup(backend, **kwargs)

    monkeypatch.setattr(worker_lifecycle, "active_deletion_for_scope", lookup)


class _Conn:
    def __init__(self, rows=None, *, routed_rows=None):
        """Mock asyncpg connection.

        ``rows`` is the default row set for any fetch.
        ``routed_rows`` is an optional dict mapping a substring (e.g.
        the table name "kg_triples") to the rows that should be
        returned when the SQL contains that substring. Used by the
        sidecar tests to seed different row sets per query without
        building a full SQL parser.
        """
        self._rows = rows or []
        self._routed = routed_rows or {}
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.executes: list[tuple[str, tuple]] = []

    async def fetch(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        for needle, payload in self._routed.items():
            if needle in sql:
                return payload
        return self._rows

    async def execute(self, sql: str, *args):
        self.executes.append((sql, args))
        # Default: INSERT successful. Tests can override the conn to
        # simulate ON CONFLICT DO NOTHING (INSERT 0 0) or failures.
        return "INSERT 0 1"

    async def fetchrow(self, sql: str, *args):
        """Like fetch but returns a single row (or None). Mirrors
        asyncpg.Connection.fetchrow."""
        self.fetch_calls.append((sql, args))
        for needle, payload in self._routed.items():
            if needle in sql:
                return payload[0] if payload else None
        return self._rows[0] if self._rows else None

    def transaction(self, *args, **kwargs):
        # Accept asyncpg's transaction kwargs (isolation, readonly)
        # so the export handler's REPEATABLE READ READ ONLY wrapper
        # works against this mock — Codex round-41.
        class _NullCtx:
            async def __aenter__(self_):
                return self_

            async def __aexit__(self_, *a):
                return False

        return _NullCtx()


class _PoolCtx:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *a):
        return False


class _TrackingTx:
    """Transaction double that records how savepoint scopes exited.

    Nested scopes used to be `conn.transaction()`; they are now
    `tx.savepoint()`. These tests assert on WHETHER a nested scope was opened
    and how it unwound, so the recorder moved with the mechanism.
    """

    def __init__(self, conn=None, *, forbid_savepoint=False):
        self.conn = conn
        self.savepoint_exits = []
        self.savepoints_opened = 0
        self._forbid = forbid_savepoint

    async def commit(self):
        return None

    async def rollback(self):
        return None

    def savepoint(self):
        if self._forbid:
            raise AssertionError("disabled audit path must not open a savepoint")
        self.savepoints_opened += 1
        parent = self

        class _Ctx:
            async def __aenter__(self_):
                return parent

            async def __aexit__(self_, exc_type, exc, tb):
                parent.savepoint_exits.append(exc_type)
                return False

        return _Ctx()


def _direct_backend(conn):
    """Backend + transaction pair for calling the domain import directly.

    Tests that bypass the route still need the (backend, tx) pair the domain
    function now takes, without installing anything into lifecycle.
    """
    from tests._charon_fake_backend import ConnBackedBackend, _FakeTx

    backend = ConnBackedBackend(conn)
    return backend, _FakeTx(conn)


def _install(monkeypatch, conn):
    """Install ``conn`` as the active persistence backend.

    charon's portability path no longer takes a driver connection; it takes a
    persistence backend and a transaction. ``ConnBackedBackend`` presents the
    ABC surface over this suite's existing mock connection, so the
    ``routed_rows`` substring routing and the ``fetch_calls`` recorder keep
    working exactly as before -- see tests/_fake_backend.py.
    """
    from tests._charon_fake_backend import install_conn_backend

    return install_conn_backend(monkeypatch, conn)


def _memory_row(
    id: str = "mem_alice1",
    owner_id: str = "alice",
    namespace: str = "alice-ns",
    category: str = "solutions",
    content: str = "hello",
):
    return {
        "id": id,
        "content": content,
        "verbatim_content": content,
        "category": category,
        "subcategory": None,
        "created": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "updated": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "owner_id": owner_id,
        "namespace": namespace,
        "permission_mode": 600,
        "quality_rating": 75,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "metadata": {"imported_from": "test"},
    }


# ─── /v1/export ──────────────────────────────────────────────────────────────


def test_export_filters_by_caller_owner_and_namespace_for_non_root(monkeypatch):
    conn = _Conn(rows=[_memory_row()])
    _install(monkeypatch, conn)

    asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_alice(),
        )
    )

    sql, args = next((sql, args) for sql, args in conn.fetch_calls if "owner_id = $" in sql)
    assert "owner_id = $" in sql
    assert "namespace = $" in sql
    assert "alice" in args
    assert "alice-ns" in args


def test_export_fetches_and_emits_distinct_verbatim_content(monkeypatch):
    # The export projection itself carries verbatim_content on all six
    # backends now, so active content and original evidence stay distinct
    # without the extra Postgres-only backfill query this test used to drive
    # (that query, and the routed_rows entry that fed it, are both gone).
    memory = _memory_row(content="compressed summary")
    memory["verbatim_content"] = "full original evidence"
    conn = _Conn(rows=[memory])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            include_secrets=True,
            user=_root(),
        )
    )

    assert env.records[0].payload["content"] == "compressed summary"
    assert env.records[0].payload["verbatim_content"] == "full original evidence"


def test_export_non_root_cross_owner_param_rejected(monkeypatch):
    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.export_memories(
                category=None,
                limit=1000,
                offset=0,
                owner_id="bob",
                namespace=None,
                include_sidecars=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 403
    # No DB fetch should have happened
    assert not conn.fetch_calls


def test_export_non_root_cross_namespace_param_rejected(monkeypatch):
    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.export_memories(
                category=None,
                limit=1000,
                offset=0,
                owner_id=None,
                namespace="other-ns",
                include_sidecars=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 403


def test_export_root_may_target_arbitrary_slice(monkeypatch):
    conn = _Conn(rows=[_memory_row(owner_id="bob", namespace="bob-ns")])
    _install(monkeypatch, conn)

    result = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id="bob",
            namespace="bob-ns",
            include_sidecars=False,
            user=_root(),
        )
    )
    sql, args = conn.fetch_calls[-1]
    assert "bob" in args
    assert "bob-ns" in args
    assert result.record_count == 1


def test_export_envelope_shape(monkeypatch):
    row = _memory_row()
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_alice(),
        )
    )

    assert env.mpf_version == "0.1.1"
    assert env.source_system == "mnemos"
    assert len(env.records) == 1
    rec = env.records[0]
    assert rec.kind == "memory"
    assert rec.payload_version == "mnemos-3.1"
    assert rec.id == "mem_alice1"
    assert rec.payload["content"] == "hello"
    # Timestamps ISO-serialized
    assert "2026-01" in rec.payload["created"]


def test_export_strips_none_payload_fields(monkeypatch):
    row = _memory_row()
    row["source_model"] = None
    row["source_provider"] = None
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_alice(),
        )
    )
    payload = env.records[0].payload
    assert "source_model" not in payload
    assert "source_provider" not in payload


def test_export_emits_integer_typed_fields_as_plain_int(monkeypatch):
    """Oracle NUMBER / Db2 DECIMAL reach the row as Decimal; export emits int.

    The export path normalizes integral Decimals to Python int so the
    envelope carries a JSON integer, not the string form of a Decimal.
    """
    from decimal import Decimal

    row = _memory_row()
    row["quality_rating"] = Decimal("75")
    row["permission_mode"] = Decimal("600")
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_alice(),
        )
    )
    payload = env.records[0].payload
    assert payload["quality_rating"] == 75
    assert isinstance(payload["quality_rating"], int)
    assert payload["permission_mode"] == 600
    assert isinstance(payload["permission_mode"], int)


def test_export_refuses_fractional_integer_field(monkeypatch):
    """A fractional integer-typed value is refused, never rounded."""
    from decimal import Decimal

    row = _memory_row()
    row["quality_rating"] = Decimal("75.5")
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    with pytest.raises(ValueError, match="quality_rating"):
        asyncio.run(
            portability.export_memories(
                category=None,
                limit=1000,
                offset=0,
                owner_id=None,
                namespace=None,
                include_sidecars=False,
                user=_alice(),
            )
        )


# ─── /v1/export — sidecar emission (CHARON v0.2) ────────────────────────────


def _kg_row(id: str = "kg_1", memory_id: str = "mem_alice1"):
    return {
        "id": id,
        "subject": "Paris",
        "predicate": "capitalOf",
        "object": "France",
        "subject_type": "place",
        "object_type": "place",
        "valid_from": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "valid_until": None,
        "memory_id": memory_id,
        "confidence": 0.95,
        "created": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "owner_id": "alice",
        "namespace": "alice-ns",
    }


def _mv_row(id: str = "ver_1", memory_id: str = "mem_alice1"):
    return {
        "id": id,
        "memory_id": memory_id,
        "version_num": 1,
        "content": "hello",
        "category": "solutions",
        "subcategory": None,
        "metadata": {"src": "test"},
        "verbatim_content": "hello verbatim",
        "owner_id": "alice",
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "snapshot_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "snapshot_by": "alice",
        "change_type": "create",
        "commit_hash": "ab" * 32,
        "parent_version_id": None,
        "branch": "main",
        "merge_parents": None,
    }


def _cv_row(memory_id: str = "mem_alice1"):
    return {
        "memory_id": memory_id,
        "owner_id": "alice",
        "winner_candidate_id": None,
        "engine_id": "apollo",
        "engine_version": "1.0",
        "compressed_content": "compressed:hello",
        "compressed_tokens": 4,
        "compression_ratio": 2.5,
        "quality_score": 0.87,
        "composite_score": 0.81,
        "scoring_profile": "balanced",
        "judge_model": "claude-opus-4-7",
        "selected_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
    }


def test_export_omits_sidecars_by_default(monkeypatch):
    """include_sidecars=False (the default) must not even SELECT from
    sidecar tables — old envelopes stay byte-identical."""
    conn = _Conn(rows=[_memory_row()])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_alice(),
        )
    )

    sql_seen = " | ".join(s for s, _ in conn.fetch_calls)
    assert "kg_triples" not in sql_seen
    assert "memory_versions" not in sql_seen
    assert "memory_compressed_variants" not in sql_seen
    assert env.kg_triples is None
    assert env.memory_versions is None
    assert env.compression_manifest is None


def test_export_with_sidecars_emits_three_arrays(monkeypatch):
    """include_sidecars=True emits all three sidecar arrays, scoped
    to the same owner+namespace as the memories query."""
    conn = _Conn(
        rows=[_memory_row()],
        routed_rows={
            "FROM kg_triples": [_kg_row()],
            "SELECT DISTINCT ON (memory_id, branch)": [
                {"memory_id": "mem_alice1", "branch": "main", "head_version_id": "ver_1"}
            ],
            "FROM memory_versions": [_mv_row()],
            "FROM memory_compressed_variants": [_cv_row()],
        },
    )
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            user=_alice(),
        )
    )

    assert env.kg_triples is not None and len(env.kg_triples) == 1
    assert env.memory_versions is not None and len(env.memory_versions) == 1
    assert env.compression_manifest is not None and len(env.compression_manifest) == 1

    # KG triple shape
    kg = env.kg_triples[0]
    assert kg["predicate"] == "capitalOf"
    assert kg["subject_literal"] == "Paris"
    assert kg["object_literal"] == "France"
    assert kg["subject_type"] == "place"
    assert kg["confidence"] == 0.95

    # memory_version shape carries DAG + snapshot fields
    mv = env.memory_versions[0]
    assert mv["record_id"] == "mem_alice1"
    assert mv["commit_hash"] == "ab" * 32
    assert mv["branch"] == "main"
    assert mv["change_type"] == "create"
    assert mv["verbatim_content"] == "hello verbatim"

    # compression_manifest shape carries judge + ratio fields
    cm = env.compression_manifest[0]
    assert cm["record_id"] == "mem_alice1"
    assert cm["engine_id"] == "apollo"
    assert cm["quality_score"] == 0.87
    assert cm["compressed_tokens"] == 4


def test_export_runs_in_repeatable_read_readonly_transaction(monkeypatch):
    """Round-41 finding: under READ COMMITTED, a concurrent
    update between the memories SELECT and a sidecar SELECT can
    produce an envelope where records[] holds old content while
    memory_versions[] holds the new HEAD — internally inconsistent
    for migration backups. The handler now wraps all reads in a
    REPEATABLE READ READ ONLY transaction so the snapshot is taken
    at the first statement and held for every subsequent SELECT.

    We can't simulate the concurrent write against the mock, but
    we can assert that the transaction context manager is opened
    with the right isolation/readonly flags, which is the
    structural guarantee the fix provides.
    """
    conn = _Conn(
        rows=[_memory_row()],
        routed_rows={
            "FROM kg_triples": [],
            "FROM memory_versions": [],
            "FROM memory_compressed_variants": [],
        },
    )
    backend = _install(monkeypatch, conn)

    asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            user=_alice(),
        )
    )

    # The snapshot is established by backend.transactional(...) now -- the
    # route owns it, and export_memories no longer opens one of its own. The
    # INVARIANT under test is unchanged and still the important one: the
    # export must run at repeatable_read, readonly.
    assert (
        backend.last_isolation == "repeatable_read"
    ), f"export must use repeatable_read isolation, got {backend.last_isolation!r}"
    assert backend.last_readonly is True, f"export transaction must be readonly, got {backend.last_readonly!r}"


def test_export_returns_413_when_sidecar_exceeds_hard_cap(monkeypatch):
    """Round-40 finding: include_sidecars=true had no per-surface
    cap, so a non-root caller could accumulate a long
    memory_versions / kg_triples history on a single memory and
    ask for limit=1+include_sidecars=true to materialize unbounded
    rows into one JSON envelope, bypassing _EXPORT_HARD_LIMIT and
    risking worker memory/latency DoS.

    The fix appends ``LIMIT cap+1`` to each sidecar SELECT and
    raises HTTPException 413 when cap+1 rows come back. This test
    seeds a fake conn that returns cap+1 memory_versions rows and
    asserts the API rejects with 413 + a guidance message rather
    than building the giant envelope.
    """
    cap = portability._EXPORT_SIDECAR_HARD_LIMIT
    over = [_mv_row(id=f"ver_{i}") for i in range(cap + 1)]

    conn = _Conn(
        rows=[_memory_row()],
        routed_rows={
            "FROM kg_triples": [],
            "FROM memory_versions": over,
            "FROM memory_compressed_variants": [],
        },
    )
    _install(monkeypatch, conn)

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            portability.export_memories(
                category=None,
                limit=1,
                offset=0,
                owner_id=None,
                namespace=None,
                include_sidecars=True,
                user=_alice(),
            )
        )
    assert exc_info.value.status_code == 413
    assert "memory_versions" in exc_info.value.detail
    assert "Narrow the slice" in exc_info.value.detail


def test_export_sidecars_constrained_to_exported_memory_ids(monkeypatch):
    """memory_versions / memory_compressed_variants queries must
    restrict to the exported memory id set so a category-filtered
    export doesn't drag in all-time DAG history."""
    rows: list[tuple[str, tuple]] = []

    class _CapturingConn(_Conn):
        async def fetch(self, sql, *args):
            rows.append((sql, args))
            return await super().fetch(sql, *args)

    conn = _CapturingConn(
        rows=[_memory_row(id="mem_42")],
        routed_rows={
            "FROM kg_triples": [],
            "FROM memory_versions": [],
            "FROM memory_compressed_variants": [],
        },
    )
    _install(monkeypatch, conn)

    asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            include_unattached_kg=False,
            user=_alice(),
        )
    )

    mv_sql, mv_args = next((s, a) for s, a in rows if "FROM memory_versions" in s)
    cv_sql, cv_args = next((s, a) for s, a in rows if "FROM memory_compressed_variants" in s)
    kg_sql, _ = next((s, a) for s, a in rows if "FROM kg_triples" in s)

    # memory_versions + compression_manifest must include the
    # memory_id IN (...) clause and the exported id alice's
    # mem_42 must appear in the params.
    assert "memory_id = ANY" in mv_sql
    assert ["mem_42"] in (list(mv_args) or [])
    assert "memory_id = ANY" in cv_sql
    # KG triples bound to the slice. First-class triples (memory_id
    # NULL) are opt-in via include_unattached_kg; default (which
    # this test does not pass) is False, so the query has the ANY
    # clause but NOT the NULL branch (Codex round-7 fix).
    assert "memory_id = ANY" in kg_sql
    assert "memory_id IS NULL" not in kg_sql


def test_export_empty_memory_set_yields_empty_sidecars(monkeypatch):
    """Empty memory result skips bound-to-memories sidecar queries
    entirely (no DB hit) and returns empty arrays."""
    conn = _Conn(rows=[])  # no memories
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            user=_alice(),
        )
    )

    assert env.records == []
    # kg_triples is still queried (not bound to memories), so empty list ≠ None
    assert env.kg_triples == []
    assert env.memory_versions == []
    assert env.compression_manifest == []

    # Verify no SELECT FROM memory_versions or memory_compressed_variants
    sql_seen = " | ".join(s for s, _ in conn.fetch_calls)
    assert "FROM memory_versions" not in sql_seen
    assert "FROM memory_compressed_variants" not in sql_seen


# ─── /v1/import ──────────────────────────────────────────────────────────────


def _envelope(records):
    return portability.MPFEnvelope(
        mpf_version="0.1.0",
        source_system="mnemos",
        records=records,
    )


def _memory_record(
    id: str = "mem_1",
    content: str = "body",
    owner_id: str = "alice",
    namespace: str = "alice-ns",
    category: str = "solutions",
    payload_version: str = "mnemos-3.1",
):
    return portability.MPFRecord(
        id=id,
        kind="memory",
        payload_version=payload_version,
        payload={
            "content": content,
            "category": category,
            "owner_id": owner_id,
            "namespace": namespace,
        },
    )


def test_import_forces_caller_owner_for_non_root(monkeypatch):
    """Non-root imports rewrite owner_id + namespace on every record
    so a malicious envelope can't smuggle bob's rows into alice's
    account by labeling them with bob's id."""
    conn = _Conn()
    _install(monkeypatch, conn)

    env = _envelope([_memory_record(owner_id="bob", namespace="bob-ns")])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1
    # The INSERT args should bind alice's identity, not bob's
    insert = next(e for e in conn.executes if "INSERT INTO memories" in e[0])
    args = insert[1]
    assert "alice" in args
    assert "alice-ns" in args
    assert "bob" not in args


def test_import_root_with_preserve_owner_honors_envelope(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record(owner_id="bob", namespace="bob-ns")])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.imported == 1
    insert = next(e for e in conn.executes if "INSERT INTO memories" in e[0])
    args = insert[1]
    assert "bob" in args
    assert "bob-ns" in args


def test_import_non_root_preserve_owner_rejected(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record()])

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 403


def test_import_accepts_v02_envelope_without_unsupported_sidecars(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record()])
    env.mpf_version = "0.2.0"

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.imported == 1


def test_request_model_retains_published_envelope_fields_and_opaque_payloads():
    raw = {
        "mpf_version": "0.1.1",
        "source_commit": "abc123",
        "records": [
            {
                "id": "future-1",
                "kind": "acme.observation",
                "payload_version": "acme-1",
                "payload": [1, 2],
            }
        ],
        "relations": [{"source_id": "a", "target_id": "b", "type": "derived_from"}],
        "compression_candidates": [{"record_id": "a"}],
        "embeddings": {"format": "inline"},
        "attestations": [{"algorithm": "test"}],
    }

    env = portability.MPFEnvelope.model_validate(raw)

    assert env.source_commit == "abc123"
    assert env.records[0].payload == [1, 2]
    assert env.relations == raw["relations"]
    assert env.compression_candidates == raw["compression_candidates"]
    assert env.embeddings == raw["embeddings"]
    assert env.attestations == raw["attestations"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("relations", [{"source_id": "a", "target_id": "b"}]),
        ("compression_candidates", [{"record_id": "a"}]),
        ("embeddings", {"format": "inline"}),
        ("attestations", [{"algorithm": "test"}]),
    ],
)
def test_import_rejects_unimplemented_published_envelope_fields_before_writes(monkeypatch, field, value):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record()])
    setattr(env, field, value)

    from fastapi import HTTPException

    with pytest.raises(HTTPException, match=field) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 415
    assert conn.executes == []


def test_import_skips_unknown_kind_with_array_payload():
    env = portability.MPFEnvelope.model_validate(
        {
            "mpf_version": "0.1.1",
            "records": [
                {
                    "id": "future-1",
                    "kind": "acme.observation",
                    "payload_version": "acme-1",
                    "payload": [1, 2],
                }
            ],
        }
    )
    conn = _Conn()

    stats = asyncio.run(
        portability._import_memories(
            *_direct_backend(conn),
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.unsupported_kinds == {"acme.observation": 1}
    assert stats.failed == 0
    assert conn.executes == []


def test_import_rejects_non_object_memory_payload_without_crashing():
    env = portability.MPFEnvelope.model_validate(
        {
            "mpf_version": "0.1.1",
            "records": [
                {
                    "id": "memory-1",
                    "kind": "memory",
                    "payload_version": "mnemos-3.1",
                    "payload": "not an object",
                }
            ],
        }
    )
    conn = _Conn()

    stats = asyncio.run(
        portability._import_memories(
            *_direct_backend(conn),
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.failed == 1
    assert "payload must be an object" in stats.errors[0]
    assert conn.executes == []


def test_import_does_not_replace_customer_metadata_with_v02_bridge(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    record = _memory_record()
    record.provenance = {
        "wasAttributedTo": {"type": "user", "id": "alice"},
        "wasGeneratedBy": {"type": "activity", "id": "job-1"},
        "generatedAtTime": "2026-08-10T00:00:00Z",
    }
    record.valid_time_start = "2026-08-09T00:00:00Z"
    record.valid_time_end = "2026-08-11T00:00:00Z"
    record.transaction_time = "2026-08-10T00:00:00Z"
    record.payload["metadata"] = {"_mnemos_charon_mpf_v0_2_record_fields": "customer-owned-value"}
    env = _envelope([record])
    env.mpf_version = "0.2.0"

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.imported == 1
    insert_args = next(args for sql, args in conn.executes if "INSERT INTO memories" in sql)
    metadata = __import__("json").loads(insert_args[4])
    # Customer-owned value at the bridge key is preserved verbatim —
    # the importer must NOT overwrite customer metadata.
    assert metadata["_mnemos_charon_mpf_v0_2_record_fields"] == "customer-owned-value"
    # The imported v0.2 envelope fields are persisted at a sibling
    # sub-key so they survive a re-export round-trip rather than
    # being silently dropped (the export side reconstructs from row
    # columns, not the bridge, so a record whose customer value
    # collides with the bridge key would otherwise lose the imported
    # v0.2 fields on round-trip).
    assert metadata["_mnemos_charon_mpf_v0_2_record_fields_imported_envelope"] == {
        "provenance": {
            "wasAttributedTo": {"type": "user", "id": "alice"},
            "wasGeneratedBy": {"type": "activity", "id": "job-1"},
            "generatedAtTime": "2026-08-10T00:00:00Z",
        },
        "valid_time_start": "2026-08-09T00:00:00Z",
        "valid_time_end": "2026-08-11T00:00:00Z",
        "transaction_time": "2026-08-10T00:00:00Z",
    }


def test_import_rejects_unimplemented_v02_deletion_log(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([])
    env.mpf_version = "0.2.0"
    env.deletion_log = [{"id": "delete-1", "record_id": "mem-1", "deleted_at": "2026-08-10"}]

    from fastapi import HTTPException

    with pytest.raises(HTTPException, match="deletion_log") as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 415


def test_import_counts_unsupported_kinds(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = portability.MPFEnvelope(
        records=[
            portability.MPFRecord(id="doc_1", kind="document", payload_version="1.10.0", payload={}),
            portability.MPFRecord(id="fact_1", kind="fact", payload_version="mpf-0.1", payload={}),
            _memory_record(),
        ]
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1
    assert stats.unsupported_kinds == {"document": 1, "fact": 1}


def test_import_payload_version_mismatch_fails(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record(payload_version="mnemos-2.4")])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 0
    assert stats.skipped == 0
    assert stats.failed == 1
    assert any("unsupported payload_version 'mnemos-2.4'" in err for err in stats.errors)


def test_import_empty_content_fails(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = _envelope([_memory_record(content="  ")])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 0
    assert stats.failed == 1
    assert any("empty content" in e for e in stats.errors)


def test_import_preserves_zero_permission_mode_and_quality_rating(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    record = _memory_record()
    record.payload["permission_mode"] = 0
    record.payload["quality_rating"] = 0

    stats = asyncio.run(
        portability.import_memories(
            envelope=_envelope([record]),
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.imported == 1
    insert_args = next(args for sql, args in conn.executes if "INSERT INTO memories" in sql)
    assert insert_args[5] == 0
    # An ordinary import stores the record private to the importing caller;
    # the access mode in the file is honored only by a trusted restore.
    assert insert_args[9] == 600


def test_trusted_restore_preserves_zero_permission_mode(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    record = _memory_record()
    record.payload["permission_mode"] = 0

    stats = asyncio.run(
        portability.import_memories(
            envelope=_envelope([record]),
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.imported == 1
    insert_args = next(args for sql, args in conn.executes if "INSERT INTO memories" in sql)
    assert insert_args[9] == 0


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("permission_mode", 888, "octal-style"),
        ("permission_mode", True, "octal-style"),
        ("quality_rating", 101, "0 to 100"),
        ("quality_rating", False, "0 to 100"),
        ("quality_rating", 50.5, "0 to 100"),
        ("permission_mode", 600.5, "octal-style"),
    ],
)
def test_import_rejects_invalid_permission_and_quality_values(monkeypatch, field, value, message):
    conn = _Conn()
    _install(monkeypatch, conn)
    record = _memory_record()
    record.payload[field] = value

    stats = asyncio.run(
        portability.import_memories(
            envelope=_envelope([record]),
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.imported == 0
    assert stats.failed == 1
    assert any(message in error for error in stats.errors)
    assert all("INSERT INTO memories" not in sql for sql, _ in conn.executes)


def test_import_enabled_audit_chain_failure_aborts_memory_import(monkeypatch):
    from mnemos.domain.portability import import_ as import_domain
    import mnemos.audit as audit_module
    import mnemos.core.config as config_module
    import mnemos.workers.audit_sealer as audit_sealer_module

    conn = _Conn()

    async def _failed_write(*args, **kwargs):
        raise RuntimeError("audit table unavailable")

    settings = type("Settings", (), {"server": type("Server", (), {"session_secret": "secret"})()})()
    monkeypatch.setattr(audit_module, "write_audit_entry", _failed_write)
    monkeypatch.setattr(config_module, "get_settings", lambda: settings)
    monkeypatch.setattr(audit_sealer_module, "audit_chain_enabled", lambda: True)
    from tests._charon_fake_backend import ConnBackedBackend

    backend = ConnBackedBackend(conn)
    backend.audit_chain = object()
    tx = _TrackingTx(conn)

    # An enabled audit chain must propagate write failures out of the
    # import so the outer transaction rolls back rather than committing
    # with a tamper-evident gap.
    with pytest.raises(RuntimeError, match="audit table unavailable"):
        asyncio.run(
            import_domain.import_memories(
                backend,
                tx,
                envelope=_envelope([_memory_record()]),
                preserve_owner=False,
                user=_alice(),
            )
        )
    # The audit savepoint unwound with the failure rather than swallowing it.
    assert RuntimeError in tx.savepoint_exits


def test_import_audit_helper_requests_failure_propagation(monkeypatch):
    from mnemos.domain.portability import import_ as import_domain
    import mnemos.audit as audit_module
    import mnemos.core.config as config_module
    import mnemos.workers.audit_sealer as audit_sealer_module

    captured = {}

    async def _write_audit_entry(*args, **kwargs):
        captured.update(kwargs)

    settings = type("Settings", (), {"server": type("Server", (), {"session_secret": "secret"})()})()
    monkeypatch.setattr(audit_module, "write_audit_entry", _write_audit_entry)
    monkeypatch.setattr(config_module, "get_settings", lambda: settings)
    monkeypatch.setattr(audit_sealer_module, "audit_chain_enabled", lambda: True)

    asyncio.run(
        import_domain._write_mpf_import_audit_entry(
            type("Backend", (), {"audit_chain": object()})(),
            _TrackingTx(),
            memory_id="mem_1",
            content="body",
            category="solutions",
            subcategory=None,
            metadata={},
            writer_id="alice",
        )
    )

    assert captured["enforce_continuity"] is True


@pytest.mark.parametrize(
    ("has_chain", "enabled", "secret"),
    [
        (False, True, "secret"),
        (True, False, "secret"),
    ],
)
def test_import_audit_disabled_paths_do_not_open_savepoint(monkeypatch, has_chain, enabled, secret):
    from mnemos.domain.portability import import_ as import_domain
    import mnemos.audit as audit_module
    import mnemos.core.config as config_module
    import mnemos.workers.audit_sealer as audit_sealer_module

    async def _unexpected_write(*args, **kwargs):
        raise AssertionError("disabled audit path must not write")

    settings = type("Settings", (), {"server": type("Server", (), {"session_secret": secret})()})()
    monkeypatch.setattr(audit_module, "write_audit_entry", _unexpected_write)
    monkeypatch.setattr(config_module, "get_settings", lambda: settings)
    monkeypatch.setattr(audit_sealer_module, "audit_chain_enabled", lambda: enabled)

    asyncio.run(
        import_domain._write_mpf_import_audit_entry(
            type("Backend", (), {"audit_chain": object() if has_chain else None})(),
            _TrackingTx(forbid_savepoint=True),
            memory_id="mem_1",
            content="body",
            category="solutions",
            subcategory=None,
            metadata={},
            writer_id="alice",
        )
    )


def test_import_audit_enabled_without_secret_refuses_to_write(monkeypatch):
    """An enabled audit chain with no configured session_secret is a
    configuration bug that would write unsignable entries; the helper
    refuses to import rather than silently skip the write."""
    from mnemos.domain.portability import import_ as import_domain
    import mnemos.audit as audit_module
    import mnemos.core.config as config_module
    import mnemos.workers.audit_sealer as audit_sealer_module

    async def _unexpected_write(*args, **kwargs):
        raise AssertionError("refused-write path must NOT call write_audit_entry")

    settings = type("Settings", (), {"server": type("Server", (), {"session_secret": ""})()})()
    monkeypatch.setattr(audit_module, "write_audit_entry", _unexpected_write)
    monkeypatch.setattr(config_module, "get_settings", lambda: settings)
    monkeypatch.setattr(audit_sealer_module, "audit_chain_enabled", lambda: True)

    with pytest.raises(RuntimeError, match="session_secret"):
        asyncio.run(
            import_domain._write_mpf_import_audit_entry(
                type("Backend", (), {"audit_chain": object()})(),
                _TrackingTx(forbid_savepoint=True),
                memory_id="mem_1",
                content="body",
                category="solutions",
                subcategory=None,
                metadata={},
                writer_id="alice",
            )
        )


def test_import_wrong_mpf_version_returns_415(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)
    env = portability.MPFEnvelope(mpf_version="999.0.0", records=[])

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 415


def test_import_idempotent_on_id_collision(monkeypatch):
    """ON CONFLICT DO NOTHING surfaces as INSERT 0 0, which the handler
    counts as skipped (not imported). Re-importing the same envelope
    should not double-count."""

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"  # always conflict

    # Round-34 + Round-36: ON CONFLICT path now verifies existing
    # memory row matches across all envelope-bound columns. Seed a
    # row that matches the handler's defaulted values
    # (permission_mode=600, quality_rating=75, metadata={},
    # subcategory/source_*=None) — the test uses _memory_record's
    # defaults which omit those fields.
    conn = _DupeConn(
        routed_rows={
            "FROM memories WHERE id = $1": [
                {
                    "content": "body",
                    "category": "solutions",
                    "subcategory": None,
                    "metadata": {},
                    "quality_rating": 75,
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                    "permission_mode": 600,
                    "source_model": None,
                    "source_provider": None,
                    "source_session": None,
                    "source_agent": None,
                    "verbatim_content": "body",
                    "created": None,
                    "updated": None,
                },
            ],
        }
    )
    _install(monkeypatch, conn)

    env = _envelope([_memory_record(id="mem_dupe")])
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 0
    assert stats.skipped == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("returns_status", [True, False])
async def test_import_audits_only_records_added_by_this_import(monkeypatch, returns_status):
    from unittest.mock import AsyncMock

    from mnemos.domain.portability import import_ as import_domain
    from mnemos.persistence.base import DuplicateMemoryError

    backend, tx = _direct_backend(_Conn())
    existing = _memory_row(id="mem_existing", content="body")
    # An omitted verbatim field in a native envelope represents a stored null.
    existing.update(metadata={}, verbatim_content=None, created=None, updated=None)
    conflict = "INSERT 0 0" if returns_status else DuplicateMemoryError("memory already exists")
    backend.memories.insert_memory = AsyncMock(side_effect=["INSERT 0 1", conflict])
    backend.memories.fetch_memory_by_id = AsyncMock(return_value=existing)
    audit = AsyncMock()
    monkeypatch.setattr(import_domain, "_write_mpf_import_audit_entry", audit)

    stats = await import_domain.import_memories(
        backend, tx,
        envelope=_envelope([_memory_record(id="mem_new"), _memory_record(id="mem_existing")]),
        preserve_owner=True, user=_root(),
    )

    assert (stats.imported, stats.skipped, stats.failed) == (1, 1, 0), stats.errors
    assert [call.kwargs["memory_id"] for call in audit.await_args_list] == ["mem_new"]


def test_import_refuses_duplicate_record_id_within_envelope(monkeypatch):
    """Two records sharing one id in a single envelope: the second is refused.

    On the PostgreSQL 19 DO SELECT path a row this transaction inserted in
    an earlier savepoint reads as fresh (its xmin is a subtransaction xid
    of the current transaction), so without an envelope-level duplicate
    check the second record would be silently dropped while the stats
    claimed an import that never landed. The importer refuses the
    duplicate loudly on every engine, before any insert is attempted.
    """
    conn = _Conn()
    _install(monkeypatch, conn)

    env = _envelope(
        [
            _memory_record(id="mem_dup"),
            _memory_record(id="mem_dup", content="a different body"),
        ]
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1
    assert stats.failed == 1
    assert any("mem_dup" in err and "duplicate record id" in err for err in stats.errors)
    # Exactly one memories INSERT was attempted: the refused duplicate
    # never reached the insert path.
    memory_inserts = [sql for sql, _ in conn.executes if "INSERT INTO memories" in sql]
    assert len(memory_inserts) == 1


def test_import_duplicate_record_id_keeps_first_record_sidecars(monkeypatch):
    """The task's item-2 reproduction: a duplicate record id must not
    disturb the FIRST record's allowlist entry or its sidecars.

    Envelope ``[record D 'FIRST', record D 'SECOND']`` plus a kg_triple
    whose ``memory_id`` is ``D``, imported as root with ``preserve_owner``
    (the path where the allowlist is keyed by the persisted id, which
    equals the record id). The second record is refused, but the FIRST
    record imported cleanly, so its kg_triple MUST attach: the stored row
    stays 'FIRST', the triple imports, exactly one failure is counted, and
    no sidecar is refused as a cross-tenant attachment.

    The defect this pins: the duplicate branch used to add ``record.id``
    to ``rejected_persisted_ids``, which on this path equals the FIRST
    record's persisted id, so the allowlist pop removed it and the first
    record's kg_triples / memory_versions were then refused with
    "record_id 'D' not in caller-owned memory id set; skipped (cross-tenant
    attachment refused)".
    """

    class _SidecarConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            if "INSERT INTO memories" in sql:
                return "INSERT 0 1"  # the FIRST record inserts cleanly
            return "INSERT 0 1"

    conn = _SidecarConn(
        routed_rows={
            # The allowlist fetch must see D as a live, caller-owned row so
            # the FIRST record's kg_triple is allowed to attach.
            "FROM memories WHERE id = ANY": [
                {"id": "D", "owner_id": "admin", "namespace": "default"},
            ],
            # The kg_triple INSERT is recorded; default INSERT 0 1 applies.
        }
    )
    _install(monkeypatch, conn)

    first = _memory_record(id="D", content="FIRST", owner_id="admin", namespace="default")
    second = _memory_record(id="D", content="SECOND", owner_id="admin", namespace="default")
    env = portability.MPFEnvelope(
        mpf_version="0.1.0",
        source_system="mnemos",
        records=[first, second],
        kg_triples=[
            {
                "id": "kg_d_1",
                "memory_id": "D",
                "subject_literal": "s",
                "predicate": "p",
                "object_literal": "o",
            }
        ],
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    # Exactly one record imported (the FIRST), exactly one failed (the
    # duplicate SECOND), and the failure is the duplicate refusal.
    assert stats.imported == 1, stats
    assert stats.failed == 1, stats
    assert any("D" in err and "duplicate record id" in err for err in stats.errors), stats.errors
    # No sidecar was refused as cross-tenant: the FIRST record's allowlist
    # entry survived, so its kg_triple attached.
    assert not any("cross-tenant attachment refused" in err for err in stats.errors), stats.errors
    # The FIRST record's content is what landed (the stored row stays
    # 'FIRST'): the kg_triple INSERT carries the triple, and the memories
    # INSERT bound 'FIRST', not 'SECOND'.
    memory_inserts = [args for sql, args in conn.executes if "INSERT INTO memories" in sql]
    assert len(memory_inserts) == 1
    assert "FIRST" in memory_inserts[0]
    assert "SECOND" not in memory_inserts[0]
    # The kg_triple was attempted (attached to D), not refused.
    kg_inserts = [sql for sql, _ in conn.executes if "kg_triples" in sql and "INSERT" in sql]
    assert len(kg_inserts) >= 1, "the FIRST record's kg_triple must attach"


def test_import_duplicate_record_id_in_middle_of_batch(monkeypatch):
    """A duplicate in the MIDDLE of a batch: only the duplicate is refused.

    ``[A, D, D, B]`` — the two D records collapse to one import of the
    first D, the duplicate D is refused, and A and B import cleanly. The
    duplicate refusal must not disturb the other records or their
    sidecars.
    """

    class _SidecarConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 1"

    conn = _SidecarConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [
                {"id": "A", "owner_id": "admin", "namespace": "default"},
                {"id": "D", "owner_id": "admin", "namespace": "default"},
                {"id": "B", "owner_id": "admin", "namespace": "default"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        mpf_version="0.1.0",
        source_system="mnemos",
        records=[
            _memory_record(id="A", content="A body", owner_id="admin", namespace="default"),
            _memory_record(id="D", content="D first", owner_id="admin", namespace="default"),
            _memory_record(id="D", content="D duplicate", owner_id="admin", namespace="default"),
            _memory_record(id="B", content="B body", owner_id="admin", namespace="default"),
        ],
        kg_triples=[
            {
                "id": "kg_d_mid",
                "memory_id": "D",
                "subject_literal": "s",
                "predicate": "p",
                "object_literal": "o",
            }
        ],
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    # A, D (first), B import; the duplicate D is refused.
    assert stats.imported == 3, stats
    assert stats.failed == 1, stats
    assert any("duplicate record id" in err for err in stats.errors), stats.errors
    assert not any("cross-tenant attachment refused" in err for err in stats.errors), stats.errors


def test_import_idempotent_collision_ignores_server_only_metadata(monkeypatch):
    """Server-stamped metadata on the stored row is not an envelope mismatch.

    The classifier marker and the provenance block are written by the server
    on every ingest, so a row written through the API carries keys the
    envelope never asserts (the import strips them from the envelope before
    classifying it). Only caller-visible metadata takes part in the conflict
    comparison; a differing caller key is still a mismatch.
    """

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"

    def _existing(metadata):
        return {
            "content": "body",
            "category": "solutions",
            "subcategory": None,
            "metadata": metadata,
            "quality_rating": 75,
            "owner_id": "alice",
            "namespace": "alice-ns",
            "permission_mode": 600,
            "source_model": None,
            "source_provider": None,
            "source_session": None,
            "source_agent": None,
            "verbatim_content": "body",
            "created": None,
            "updated": None,
        }

    def _import():
        return asyncio.run(
            portability.import_memories(
                envelope=_envelope([_memory_record(id="mem_dupe")]),
                preserve_owner=False,
                user=_alice(),
            )
        )

    stamped = {
        "secret_field_classifiers": {"content": 1, "verbatim_content": 1},
        "_provenance": {
            "v": 1,
            "principal": "alice",
            "key_id": None,
            "at": "2026-01-01T00:00:00+00:00",
            "signed": False,
            "sig": None,
        },
    }
    _install(monkeypatch, _DupeConn(routed_rows={"FROM memories WHERE id = $1": [_existing(stamped)]}))
    stats = _import()
    assert stats.failed == 0, stats.errors
    assert stats.skipped == 1

    _install(monkeypatch, _DupeConn(routed_rows={"FROM memories WHERE id = $1": [_existing({"project": "other"})]}))
    stats = _import()
    assert stats.skipped == 0
    assert stats.failed == 1
    assert "metadata differ" in stats.errors[0]


def test_import_idempotent_collision_compares_distinct_verbatim_from_projection(monkeypatch):
    """Older core projections omit verbatim_content on conflict retries."""

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"

    existing = {
        "content": "compressed summary",
        "category": "solutions",
        "subcategory": None,
        "metadata": {},
        "quality_rating": 75,
        "owner_id": "alice",
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "created": None,
        "updated": None,
    }
    # fetch_memory_by_id's projection now includes verbatim_content on every
    # backend, so the stored value arrives with the row instead of via a
    # second, Postgres-only "SELECT verbatim_content FROM memories" query.
    existing["verbatim_content"] = "full original evidence"
    conn = _DupeConn(routed_rows={"SELECT content, category": [existing]})
    _install(monkeypatch, conn)
    record = _memory_record(id="mem_dupe_verbatim")
    record.payload["content"] = "compressed summary"
    record.payload["verbatim_content"] = "full original evidence"

    stats = asyncio.run(
        portability.import_memories(
            envelope=_envelope([record]),
            preserve_owner=False,
            user=_alice(),
        )
    )

    assert stats.failed == 0
    assert stats.skipped == 1
    # The distinct verbatim value still participates in the conflict
    # comparison -- it just comes from the row projection now. Assert the
    # extra round-trip is GONE rather than that it happened.
    assert not any(
        "SELECT verbatim_content FROM memories" in sql for sql, _ in conn.fetch_calls
    ), "the Postgres-only verbatim backfill query should no longer be issued"


def test_import_rejected_conflict_blocks_sidecar_attachment(monkeypatch):
    """Round-35 finding: under root + preserve_owner=true, a memory
    record whose ON CONFLICT row mismatches the envelope (different
    content) is marked failed — but earlier code populated id_remap
    BEFORE the verification, leaving sidecar references rewritable
    to the stale DB row. Without the round-35 fix, a kg_triples
    entry referencing that record_id would still attach to the
    pre-existing memory because it legitimately exists in DB and
    passes the unscoped allowlist SELECT.

    Setup: envelope claims memory id ``mem_alice1`` with content
    ``new body``; DB already has ``mem_alice1`` with ``stale body``.
    Conflict-row check rejects the memory record. The kg_triples
    sidecar entry referencing ``mem_alice1`` MUST be refused — not
    attached to the stale row.
    """

    class _MismatchConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            if "INSERT INTO memories" in sql:
                return "INSERT 0 0"  # always conflict
            return "INSERT 0 1"

    conn = _MismatchConn(
        routed_rows={
            # The conflict-row verification SELECT — DB content does NOT
            # match envelope's "new body" claim. Other envelope-bound
            # columns match the defaults so only `content` triggers the
            # rejection.
            "FROM memories WHERE id = $1": [
                {
                    "content": "stale body",
                    "category": "solutions",
                    "subcategory": None,
                    "metadata": {},
                    "quality_rating": 75,
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                    "permission_mode": 600,
                    "source_model": None,
                    "source_provider": None,
                    "source_session": None,
                    "source_agent": None,
                    "verbatim_content": None,
                    "created": None,
                    "updated": None,
                },
            ],
            # Allowlist SELECT (unscoped under root + preserve_owner)
            # would normally find the existing row.
            "SELECT id, owner_id, namespace FROM memories": [
                _allowlist_row(memory_id="mem_alice1"),
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        mpf_version="0.1.0",
        records=[_memory_record(id="mem_alice1", content="new body")],
        kg_triples=[_kg_sidecar_entry()],
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.failed >= 1
    assert any("(content differ)" in err for err in stats.errors), stats.errors
    # The kg_triples sidecar MUST NOT attach to the rejected record.
    assert stats.sidecars_imported.get("kg_triples", 0) == 0
    assert all("INSERT INTO kg_triples" not in sql for sql, _ in conn.executes), (
        "kg_triples must not be inserted when its referenced memory "
        "record was rejected by the conflict-row verification"
    )


def test_import_rejects_conflict_on_stale_permission_mode(monkeypatch):
    """Round-36 finding: round-34 conflict-row check only compared
    content/owner/namespace, leaving stale permission_mode (used
    for federation visibility per the schema), category, metadata,
    quality_rating, source_*, and subcategory free to authorize
    sidecar attachment after a mismatch.

    Setup: envelope claims memory id ``mem_alice1`` with the
    default permission_mode (600 / private). DB has the same id +
    same content + same owner/ns BUT permission_mode=644 (a
    federation-visible value). Without the round-36 fix the
    conflict-row check passes (content/owner/ns all match) and
    sidecars attach to the federation-visible row. With the fix
    the permission_mode mismatch rejects the record AND refuses
    the kg_triples sidecar.
    """

    class _MismatchConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            if "INSERT INTO memories" in sql:
                return "INSERT 0 0"
            return "INSERT 0 1"

    conn = _MismatchConn(
        routed_rows={
            "FROM memories WHERE id = $1": [
                {
                    "content": "body",
                    "category": "solutions",
                    "subcategory": None,
                    "metadata": {},
                    "quality_rating": 75,
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                    # Mismatch — envelope defaults to 600, DB has 644.
                    "permission_mode": 644,
                    "source_model": None,
                    "source_provider": None,
                    "source_session": None,
                    "source_agent": None,
                    "verbatim_content": None,
                    "created": None,
                    "updated": None,
                },
            ],
            "SELECT id, owner_id, namespace FROM memories": [
                _allowlist_row(memory_id="mem_alice1"),
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        mpf_version="0.1.0",
        records=[_memory_record(id="mem_alice1")],
        kg_triples=[_kg_sidecar_entry()],
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.failed >= 1
    assert any(
        "(permission_mode differ)" in err for err in stats.errors
    ), f"expected permission_mode mismatch error in {stats.errors!r}"
    assert stats.sidecars_imported.get("kg_triples", 0) == 0
    assert all("INSERT INTO kg_triples" not in sql for sql, _ in conn.executes)


def test_import_disables_timestamp_tolerance_for_freshly_inserted_records(monkeypatch):
    """Round-39 finding: round-38's COALESCE-tolerance for omitted
    sidecar timestamps was over-broad. For a memory just inserted
    in this transaction, an INSERT 0 0 on memory_versions /
    kg_triples / compression_manifest cannot be an idempotent
    retry — those tables retain prior-lifetime rows that survive
    memory deletion. The omitted-timestamp tolerance lets stale
    history attach to fresh memories. Round-39 fix gates the
    tolerance on whether the referenced record_id is in the
    inserted_record_ids set populated by the records loop.

    Setup: envelope inserts a brand-new memory (first INSERT 1)
    AND its memory_versions sidecar entry has snapshot_at omitted
    AND the DB simulates a retained prior-lifetime memory_versions
    row that matches every other column. Without the round-39
    gate, round-38 tolerance would skip the snapshot_at compare
    and the stale row would land on authorized_version_ids,
    handing branch-restore a stale HEAD. With the round-39 gate,
    snapshot_at compare runs strictly, the row is rejected, AND
    because the record was freshly inserted the all-or-nothing
    rule rolls back the whole transaction with a 500.
    """

    class _StaleMVConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            if "INSERT INTO memory_versions" in sql:
                return "INSERT 0 0"  # collision with retained row
            if "INSERT INTO memories" in sql:
                return "INSERT 0 1"  # the memory itself is fresh
            return "INSERT 0 1"

    mv_entry = _mv_sidecar_entry()
    mv_entry.pop("snapshot_at", None)

    stale_prior_lifetime = {
        "memory_id": mv_entry["record_id"],
        "owner_id": "alice",
        "namespace": "alice-ns",
        "version_num": mv_entry["version_num"],
        "content": mv_entry["content"],
        "commit_hash": mv_entry["commit_hash"],
        "parent_version_id": None,
        "branch": mv_entry["branch"],
        "merge_parents": None,
        "category": mv_entry.get("category"),
        "subcategory": mv_entry.get("subcategory"),
        "metadata": mv_entry.get("metadata") or {},
        "verbatim_content": mv_entry.get("verbatim_content"),
        "permission_mode": mv_entry.get("permission_mode") or 600,
        "source_model": mv_entry.get("source_model"),
        "source_provider": mv_entry.get("source_provider"),
        "source_session": mv_entry.get("source_session"),
        "source_agent": mv_entry.get("source_agent"),
        # The single divergence — DB has a NOW() value the envelope
        # cannot have produced, because this is a retained
        # prior-lifetime row, not an idempotent retry of the
        # current import.
        "snapshot_at": datetime(2025, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
        "snapshot_by": mv_entry.get("snapshot_by"),
        "change_type": mv_entry.get("change_type") or "create",
    }
    conn = _StaleMVConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "FROM memory_versions WHERE id = $1::uuid": [stale_prior_lifetime],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[mv_entry],
    )

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_root(),
            )
        )
    # All-or-nothing rule fires because mem_alice1 was freshly
    # inserted AND its memory_versions sidecar entry failed.
    assert exc_info.value.status_code == 500
    assert "memory_versions sidecar had failed entries" in exc_info.value.detail


def test_import_idempotent_when_sidecar_envelopes_omit_optional_timestamps(monkeypatch):
    """Round-38 finding: kg_triples (valid_from, created),
    memory_versions (snapshot_at), and compression_manifest
    (selected_at) all use COALESCE($N, NOW()) on INSERT. When an
    envelope omits any of these, the first import succeeds (DB
    stores NOW()). On idempotent retry, the envelope still has
    None for that field, so strict-equality conflict verification
    rejects the row as 'stale prior-lifetime' even though the
    only difference is the DB-generated default the verifier
    can't see in the envelope. Round-38 fix tolerates the mismatch
    only when the envelope omitted the field — the DB-generated
    default is the right answer for that case.

    Setup: envelope sidecars omit valid_from/created (kg),
    snapshot_at (mv), selected_at (cm). DB rows match across all
    other columns and carry NOW() in those slots. The handler must
    count all three as skipped, not failed.
    """

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"

    kg_entry = _kg_sidecar_entry()
    kg_entry.pop("valid_from", None)
    kg_entry.pop("created", None)

    mv_entry = _mv_sidecar_entry()
    mv_entry.pop("snapshot_at", None)

    cm_entry = _cm_sidecar_entry()
    cm_entry.pop("selected_at", None)

    db_now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    matching_kg = {
        "subject": kg_entry["subject_literal"],
        "predicate": kg_entry["predicate"],
        "object": kg_entry["object_literal"],
        "subject_type": kg_entry.get("subject_type"),
        "object_type": kg_entry.get("object_type"),
        "memory_id": kg_entry.get("memory_id"),
        "confidence": kg_entry.get("confidence"),
        "owner_id": "alice",
        "namespace": "alice-ns",
        # COALESCE-stored DB defaults — round-38 must tolerate
        # these even though the envelope has None.
        "valid_from": db_now,
        "valid_until": None,
        "created": db_now,
    }
    matching_mv = {
        "memory_id": mv_entry["record_id"],
        "owner_id": "alice",
        "namespace": "alice-ns",
        "version_num": mv_entry["version_num"],
        "content": mv_entry["content"],
        "commit_hash": mv_entry["commit_hash"],
        "parent_version_id": None,
        "branch": mv_entry["branch"],
        "merge_parents": None,
        "category": mv_entry.get("category"),
        "subcategory": mv_entry.get("subcategory"),
        "metadata": mv_entry.get("metadata") or {},
        "verbatim_content": mv_entry.get("verbatim_content"),
        "permission_mode": mv_entry.get("permission_mode") or 600,
        "source_model": mv_entry.get("source_model"),
        "source_provider": mv_entry.get("source_provider"),
        "source_session": mv_entry.get("source_session"),
        "source_agent": mv_entry.get("source_agent"),
        # Same: DB has the COALESCE'd NOW() value.
        "snapshot_at": db_now,
        "snapshot_by": mv_entry.get("snapshot_by"),
        "change_type": mv_entry.get("change_type") or "create",
    }
    matching_cm = {
        "owner_id": "alice",
        "winner_candidate_id": cm_entry.get("winner_contest_id"),
        "engine_id": cm_entry["engine_id"],
        "engine_version": cm_entry.get("engine_version"),
        "compressed_content": cm_entry.get("compressed_content"),
        "compressed_tokens": cm_entry.get("compressed_tokens"),
        "compression_ratio": cm_entry.get("compression_ratio"),
        "quality_score": cm_entry.get("quality_score"),
        "composite_score": cm_entry.get("composite_score"),
        "scoring_profile": cm_entry.get("scoring_profile") or "balanced",
        "judge_model": cm_entry.get("judge_model"),
        # Same: DB has COALESCE'd NOW() value.
        "selected_at": db_now,
    }
    conn = _DupeConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "FROM memory_versions WHERE id = $1::uuid": [matching_mv],
            "FROM kg_triples WHERE id = $1": [matching_kg],
            "FROM memory_compressed_variants": [matching_cm],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[],
        kg_triples=[kg_entry],
        memory_versions=[mv_entry],
        compression_manifest=[cm_entry],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.sidecars_failed == {}, (
        f"timestamp omission should not fail conflict verification "
        f"on idempotent retry, but got {stats.sidecars_failed!r} "
        f"with errors {stats.errors!r}"
    )
    assert stats.sidecars_skipped == {
        "kg_triples": 1,
        "memory_versions": 1,
        "compression_manifest": 1,
    }


def test_import_early_validation_rejection_blocks_sidecar(monkeypatch):
    """Reject sidecars for an unsupported record even if its ID already exists."""
    conn = _Conn(
        routed_rows={
            "SELECT id, owner_id, namespace FROM memories": [
                _allowlist_row(memory_id="mem_alice1"),
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        mpf_version="0.1.0",
        records=[_memory_record(id="mem_alice1", payload_version="mnemos-2.4")],
        kg_triples=[_kg_sidecar_entry()],
        memory_versions=[_mv_sidecar_entry()],
        compression_manifest=[_cm_sidecar_entry()],
    )

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.imported == 0
    assert stats.skipped == 0
    assert stats.failed == 1
    assert any("mem_alice1: unsupported payload_version" in err for err in stats.errors)
    assert stats.sidecars_imported == {}
    assert stats.sidecars_failed == {"kg_triples": 1, "memory_versions": 1, "compression_manifest": 1}
    assert all(not sql.startswith("INSERT INTO ") for sql, _ in conn.executes)


def test_import_accepts_011_envelope(monkeypatch):
    """Forward-compat ratchet: 0.1.1 envelopes import cleanly against
    the same handler. The required-fields contract didn't change in
    the patch bump."""
    conn = _Conn()
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        mpf_version="0.1.1",
        records=[_memory_record(id="mem_011")],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1


# ─── /v1/import — sidecar consumption (CHARON v0.2) ─────────────────────────


def _kg_sidecar_entry(
    id: str = "kg_1",
    predicate: str = "capitalOf",
    subject: str = "Paris",
    obj: str = "France",
    owner_id: str = "alice",
    namespace: str = "alice-ns",
):
    return {
        "id": id,
        "predicate": predicate,
        "subject_literal": subject,
        "object_literal": obj,
        "subject_type": "place",
        "object_type": "place",
        "memory_id": "mem_alice1",
        "confidence": 0.9,
        "valid_from": "2026-01-01T00:00:00+00:00",
        "created": "2026-01-01T00:00:00+00:00",
        "owner_id": owner_id,
        "namespace": namespace,
    }


def _mv_sidecar_entry(
    id: str = "00000000-0000-0000-0000-000000000001",
    record_id: str = "mem_alice1",
    owner_id: str = "alice",
    namespace: str = "alice-ns",
):
    return {
        "id": id,
        "record_id": record_id,
        "version_num": 1,
        "content": "version body",
        "category": "solutions",
        "verbatim_content": "verbatim",
        "owner_id": owner_id,
        "namespace": namespace,
        "permission_mode": 600,
        "snapshot_at": "2026-01-01T00:00:00+00:00",
        "change_type": "create",
        "commit_hash": "abc123",
        "branch": "main",
    }


# Standard test fixture's derived id under non-root path:
# The id an ordinary import stores alice's 'mem_alice1' record with body 'body' under.
_ALICE_MEM_ALICE1_DERIVED = recorded_memory_id(
    "alice", "alice-ns", described_concept("mem_alice1", None), "mem_alice1", "body"
)


def _allowlist_row(memory_id="mem_alice1", owner_id="alice", namespace="alice-ns"):
    """Routed-fetch row for the allowlist SELECT issued before sidecar
    imports. Mirrors what `_build_referenced_memory_allowlist` expects:
    a memories row with id + owner_id + namespace columns.

    Default uses verbatim "mem_alice1" since CHARON v0.2 restricts
    memory_versions sidecar imports to the root + preserve_owner=true
    path, where envelope ids are kept as-is. Tests exercising
    non-root records-only id rewrite pass
    `memory_id=_ALICE_MEM_ALICE1_DERIVED` explicitly."""
    return {"id": memory_id, "owner_id": owner_id, "namespace": namespace}


def _cm_sidecar_entry(
    record_id: str = "mem_alice1",
    owner_id: str = "alice",
):
    return {
        "record_id": record_id,
        "engine_id": "apollo",
        "engine_version": "1.0",
        "compressed_content": "compressed:body",
        "compressed_tokens": 4,
        "compression_ratio": 2.5,
        "quality_score": 0.87,
        "composite_score": 0.81,
        "scoring_profile": "balanced",
        "judge_model": "claude-opus-4-7",
        "selected_at": "2026-01-01T00:00:00+00:00",
        "owner_id": owner_id,
    }


def test_import_kg_triples_sidecar_imports_with_caller_owner_for_non_root(monkeypatch):
    """Same anti-smuggling rule as memories — non-root rewrites
    owner_id + namespace on every kg_triple to the caller's identity."""
    # Non-root records-loop derives a caller-scoped id; the allowlist
    # row + sidecar memory_id remap target the derived id.
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id=_ALICE_MEM_ALICE1_DERIVED)],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        kg_triples=[_kg_sidecar_entry(owner_id="bob", namespace="bob-ns")],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1
    assert stats.sidecars_imported == {"kg_triples": 1}

    kg_insert = next(e for e in conn.executes if "INSERT INTO kg_triples" in e[0])
    args = kg_insert[1]
    # Caller identity wins; the bob/bob-ns labels in the envelope are dropped.
    assert "alice" in args
    assert "alice-ns" in args
    assert "bob" not in args
    assert "bob-ns" not in args


def test_import_kg_triples_root_preserve_owner_honors_envelope(monkeypatch):
    # preserve_owner=True: sidecar's stated owner+ns must match the
    # referenced memory's actual owner+ns. Here the kg_triple claims
    # bob/bob-ns; the allowlist says mem_alice1 IS owned by bob/bob-ns
    # (root-driven cross-tenant migration scenario, not a smuggle).
    # preserve_owner=true keeps envelope id verbatim — explicit
    # memory_id="mem_alice1" in the allowlist row.
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_alice1", owner_id="bob", namespace="bob-ns")
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        kg_triples=[_kg_sidecar_entry(owner_id="bob", namespace="bob-ns")],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_imported == {"kg_triples": 1}
    kg_insert = next(e for e in conn.executes if "INSERT INTO kg_triples" in e[0])
    args = kg_insert[1]
    assert "bob" in args
    assert "bob-ns" in args


def test_import_kg_triples_missing_predicate_failed(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)

    bad = _kg_sidecar_entry()
    bad.pop("predicate")
    env = portability.MPFEnvelope(records=[], kg_triples=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.sidecars_imported == {}
    assert stats.sidecars_failed == {"kg_triples": 1}
    assert any("missing required" in e and "kg_triples" in e for e in stats.errors)
    # Critically: no INSERT executed for the malformed row.
    assert not any("INSERT INTO kg_triples" in e[0] for e in conn.executes)


def test_import_memory_versions_sidecar_imports(monkeypatch):
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            # Post-import v1 verification SELECT — return mem_alice1 as
            # covered so the rollback path doesn't fire.
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[_mv_sidecar_entry()],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_imported == {"memory_versions": 1}
    mv_insert = next(e for e in conn.executes if "INSERT INTO memory_versions" in e[0])
    args = mv_insert[1]
    assert "mem_alice1" in args
    # CHARON v0.2 restricts memory_versions sidecar import to root +
    # preserve_owner=true (Path B from round-24). On that path the
    # envelope's commit_hash is preserved verbatim.
    assert "abc123" in args  # commit_hash kept verbatim under root
    assert "main" in args  # branch


def test_import_memory_versions_missing_required_fails(monkeypatch):
    conn = _Conn()
    _install(monkeypatch, conn)

    bad = _mv_sidecar_entry()
    bad["content"] = ""  # required field empty
    env = portability.MPFEnvelope(records=[], memory_versions=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_failed == {"memory_versions": 1}
    assert not any("INSERT INTO memory_versions" in e[0] for e in conn.executes)


def test_import_compression_manifest_sidecar_imports(monkeypatch):
    # Non-root records-loop derives a caller-scoped id.
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id=_ALICE_MEM_ALICE1_DERIVED)],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        compression_manifest=[_cm_sidecar_entry()],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.sidecars_imported == {"compression_manifest": 1}
    cm_insert = next(e for e in conn.executes if "INSERT INTO memory_compressed_variants" in e[0])
    args = cm_insert[1]
    # Non-root: records-loop derived memory_id; sidecar remap
    # translated record_id to the derived id before INSERT.
    assert _ALICE_MEM_ALICE1_DERIVED in args
    assert "apollo" in args
    # No namespace column on this table — caller's namespace must NOT
    # appear in the args list (only owner_id is bound).
    assert "alice-ns" not in args


def test_import_all_three_sidecars_under_one_envelope(monkeypatch):
    """Most realistic scenario: a CHARON round-trip envelope with one
    memory + a triple + a version + a compression entry. Per-surface
    counters break out cleanly."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        kg_triples=[_kg_sidecar_entry()],
        memory_versions=[_mv_sidecar_entry()],
        compression_manifest=[_cm_sidecar_entry()],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.imported == 1
    assert stats.sidecars_imported == {
        "kg_triples": 1,
        "memory_versions": 1,
        "compression_manifest": 1,
    }


def test_import_sidecar_idempotent_on_id_collision(monkeypatch):
    """Re-importing the same kg_triples / memory_versions /
    compression_manifest envelope is a no-op — counts as skipped,
    not imported."""

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"

    # records=[] → no id remap → sidecars reference verbatim mem_alice1.
    # Round-23 fix: ON CONFLICT skip path now verifies the existing
    # memory_versions row matches the envelope claim. Seed a matching
    # row so the idempotent re-import test still passes.
    mv_entry = _mv_sidecar_entry()
    # Zero is a valid octal-style permission mode.  The conflict check must
    # default only None, not treat this value as absent.
    mv_entry["permission_mode"] = 0
    matching_existing = {
        "memory_id": mv_entry["record_id"],
        "owner_id": "alice",
        "namespace": "alice-ns",
        "version_num": mv_entry["version_num"],
        "content": mv_entry["content"],
        "commit_hash": mv_entry["commit_hash"],
        "parent_version_id": None,
        "branch": mv_entry["branch"],
        "merge_parents": None,
        "category": mv_entry.get("category"),
        "subcategory": mv_entry.get("subcategory"),
        "metadata": mv_entry.get("metadata") or {},
        "verbatim_content": mv_entry.get("verbatim_content"),
        "permission_mode": mv_entry["permission_mode"],
        "source_model": mv_entry.get("source_model"),
        "source_provider": mv_entry.get("source_provider"),
        "source_session": mv_entry.get("source_session"),
        "source_agent": mv_entry.get("source_agent"),
        "snapshot_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        "snapshot_by": mv_entry.get("snapshot_by"),
        "change_type": mv_entry.get("change_type") or "create",
    }
    # Round-30: kg_triples ON CONFLICT now does exact-match too,
    # so seed a matching kg row for the dupe-conn test.
    kg_entry = _kg_sidecar_entry()
    matching_kg = {
        "subject": kg_entry["subject_literal"],
        "predicate": kg_entry["predicate"],
        "object": kg_entry["object_literal"],
        "subject_type": kg_entry.get("subject_type"),
        "object_type": kg_entry.get("object_type"),
        "memory_id": kg_entry.get("memory_id"),
        "confidence": kg_entry.get("confidence"),
        "owner_id": "alice",
        "namespace": "alice-ns",
        "valid_from": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        "valid_until": None,
        "created": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
    }
    # Round-32: compression_manifest now does exact-match too —
    # seed a matching cm row.
    cm_entry = _cm_sidecar_entry()
    matching_cm = {
        "owner_id": "alice",
        "winner_candidate_id": cm_entry.get("winner_contest_id"),
        "engine_id": cm_entry["engine_id"],
        "engine_version": cm_entry.get("engine_version"),
        "compressed_content": cm_entry.get("compressed_content"),
        "compressed_tokens": cm_entry.get("compressed_tokens"),
        "compression_ratio": cm_entry.get("compression_ratio"),
        "quality_score": cm_entry.get("quality_score"),
        "composite_score": cm_entry.get("composite_score"),
        "scoring_profile": cm_entry.get("scoring_profile") or "balanced",
        "judge_model": cm_entry.get("judge_model"),
        "selected_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
    }
    conn = _DupeConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "FROM memory_versions WHERE id = $1::uuid": [matching_existing],
            "FROM kg_triples WHERE id = $1": [matching_kg],
            "FROM memory_compressed_variants": [matching_cm],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[],
        kg_triples=[_kg_sidecar_entry()],
        memory_versions=[mv_entry],
        compression_manifest=[_cm_sidecar_entry()],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_imported == {}
    assert stats.sidecars_skipped == {
        "kg_triples": 1,
        "memory_versions": 1,
        "compression_manifest": 1,
    }


def test_import_no_sidecars_means_no_sidecar_inserts(monkeypatch):
    """A 0.1.0-shape envelope with sidecar fields absent must not
    trigger any sidecar INSERTs."""
    conn = _Conn()
    _install(monkeypatch, conn)

    env = _envelope([_memory_record(id="mem_alice1")])
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.imported == 1
    assert stats.sidecars_imported == {}
    assert not any(
        "kg_triples" in e[0] or "memory_versions" in e[0] or "memory_compressed_variants" in e[0] for e in conn.executes
    )


def test_import_kg_metadata_aborts_entire_migration(monkeypatch):
    """A kg_triple carrying metadata cannot be silently dropped
    (records would commit without their graph) or partially skipped
    (graph lost). The import must fail closed BEFORE any records
    commit so the operator either strips metadata or upgrades the
    target's kg_triples schema to a metadata column."""
    conn = _Conn()
    _install(monkeypatch, conn)
    triple = _kg_sidecar_entry(id="cognee-edge-1")
    triple["memory_id"] = None
    triple["metadata"] = {"cognee": {"edge_properties": {"rank": 1}}}
    env = portability.MPFEnvelope(records=[], kg_triples=[triple])

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=False,
                import_unattached_kg=True,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 415
    assert "kg_triples metadata" in exc.value.detail
    # No INSERT against memories or kg_triples must have happened —
    # the whole transaction must roll back.
    assert not any("INSERT INTO memories" in sql for sql, _ in conn.executes)
    assert not any("INSERT INTO kg_triples" in sql for sql, _ in conn.executes)


# ─── /v1/import — cross-tenant attachment defense (Codex finding #3) ────────


def test_import_kg_triple_referencing_foreign_memory_id_rejected(monkeypatch):
    """Attack scenario: alice posts a kg_triple with memory_id =
    'mem_bob_secret', a memory she does NOT own. The records loop
    skips bob's row via ON CONFLICT (id) DO NOTHING, but without the
    allowlist gate the kg_triple would attach to bob's memory under
    alice's owner_id+namespace, poisoning bob's read paths.

    Allowlist SELECT must return ZERO rows (alice does not own
    mem_bob_secret), and the helper must reject the entry, count it
    under sidecars_failed, and execute no INSERT against kg_triples."""
    conn = _Conn(
        routed_rows={
            # Allowlist returns nothing — alice owns no matching memory.
            "FROM memories WHERE id = ANY": [],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[],
        kg_triples=[_kg_sidecar_entry(id="kg_attack")],
    )
    # Override the entry's memory_id to point at bob.
    env.kg_triples[0]["memory_id"] = "mem_bob_secret"

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.sidecars_imported == {}
    assert stats.sidecars_failed == {"kg_triples": 1}
    assert any(
        "mem_bob_secret" in e and "not in caller-owned" in e for e in stats.errors
    ), f"expected rejection error, got {stats.errors}"
    assert not any("INSERT INTO kg_triples" in e[0] for e in conn.executes)


def test_import_memory_version_referencing_foreign_record_id_rejected(monkeypatch):
    """Same attack via memory_versions — alice tries to attach
    authoritative version history to bob's record_id."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [],
        }
    )
    _install(monkeypatch, conn)

    bad = _mv_sidecar_entry()
    bad["record_id"] = "mem_bob_secret"
    env = portability.MPFEnvelope(records=[], memory_versions=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_failed == {"memory_versions": 1}
    assert any(
        "mem_bob_secret" in e and "not in caller-owned" in e for e in stats.errors
    ), f"expected rejection error, got {stats.errors}"
    assert not any("INSERT INTO memory_versions" in e[0] for e in conn.executes)


def test_import_compression_manifest_referencing_foreign_record_id_rejected(monkeypatch):
    """Same attack via compression_manifest — would let alice plant
    arbitrary compressed_content + judge scores on bob's memory."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [],
        }
    )
    _install(monkeypatch, conn)

    bad = _cm_sidecar_entry()
    bad["record_id"] = "mem_bob_secret"
    env = portability.MPFEnvelope(records=[], compression_manifest=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    assert stats.sidecars_failed == {"compression_manifest": 1}
    assert any(
        "mem_bob_secret" in e and "not in caller-owned" in e for e in stats.errors
    ), f"expected rejection error, got {stats.errors}"
    assert not any("INSERT INTO memory_compressed_variants" in e[0] for e in conn.executes)


def test_import_kg_triple_with_no_memory_id_is_first_class(monkeypatch):
    """A kg_triple without memory_id is a stand-alone fact (e.g.
    Graphiti-style first-class triple). When the caller asks for such
    rows it should NOT be rejected by the allowlist gate — there's no
    memory FK to validate."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [],
        }
    )
    _install(monkeypatch, conn)

    free = _kg_sidecar_entry(id="kg_first_class")
    free.pop("memory_id")  # first-class triple
    env = portability.MPFEnvelope(records=[], kg_triples=[free])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            import_unattached_kg=True,
            user=_alice(),
        )
    )
    assert stats.sidecars_imported == {"kg_triples": 1}
    assert stats.sidecars_failed == {}


def test_import_preserve_owner_rejects_owner_namespace_mismatch(monkeypatch):
    """Under preserve_owner=true: sidecar's stated owner+ns MUST
    match the referenced memory's actual owner+ns. If a root caller
    posts a kg_triple stamped owner=bob+ns=bob-ns referencing a
    memory_id that DB says is owned by carol, reject."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_carol_real", owner_id="carol", namespace="carol-ns")
            ],
        }
    )
    _install(monkeypatch, conn)

    bad = _kg_sidecar_entry(owner_id="bob", namespace="bob-ns")
    bad["memory_id"] = "mem_carol_real"
    env = portability.MPFEnvelope(records=[], kg_triples=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_failed == {"kg_triples": 1}
    assert any(
        "mem_carol_real" in e and "carol" in e.lower() for e in stats.errors
    ), f"expected owner-mismatch rejection, got {stats.errors}"


def test_import_compression_manifest_cross_namespace_same_owner_rejected(monkeypatch):
    """Codex review #2: alice in ns_A submits a compression_manifest
    referencing alice's OWN memory in ns_B. The previous fix passed
    require_namespace_match=False because the variants table has no
    namespace column — but the threat model is that compressed
    content in ns_B gets poisoned by alice acting from ns_A.

    Validation must use the referenced memory's namespace, not the
    variants table's lack of one. Allowlist returns mem_alice_in_B
    as alice/ns_B; the caller is alice/ns_A — namespace mismatch
    must reject."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_alice_in_B", owner_id="alice", namespace="ns_B"),
            ],
        }
    )
    _install(monkeypatch, conn)

    bad = _cm_sidecar_entry()
    bad["record_id"] = "mem_alice_in_B"
    env = portability.MPFEnvelope(records=[], compression_manifest=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=UserContext(
                user_id="alice",
                group_ids=[],
                role="user",
                namespace="ns_A",
                authenticated=True,
            ),
        )
    )
    assert stats.sidecars_failed == {"compression_manifest": 1}
    # An ordinary import attaches dependent rows only to records the same
    # envelope carries, so a memory outside it is refused before its
    # namespace is even compared.
    assert any("mem_alice_in_B" in e and "refused" in e for e in stats.errors), stats.errors
    assert not any("INSERT INTO memory_compressed_variants" in e[0] for e in conn.executes)


def test_import_full_memory_versions_coverage_passes(monkeypatch):
    """Partial coverage is tested in ``test_version_restore_coverage.py``.
    When every record HAS a v1 in the sidecar, the import proceeds normally.
    Runs under root + preserve_owner=true (the only path that
    accepts memory_versions sidecars in CHARON v0.2)."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_a"),
                _allowlist_row(memory_id="mem_b"),
            ],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_a"},
                {"memory_id": "mem_b"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[
            _memory_record(id="mem_a"),
            _memory_record(id="mem_b"),
        ],
        memory_versions=[
            {**_mv_sidecar_entry(), "record_id": "mem_a", "id": "00000000-0000-0000-0000-000000000aaa"},
            {**_mv_sidecar_entry(), "record_id": "mem_b", "id": "00000000-0000-0000-0000-000000000bbb"},
        ],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.imported == 2
    assert stats.sidecars_imported.get("memory_versions") == 2


def test_import_memory_versions_restores_branch_head(monkeypatch):
    """Codex review #2: after memory_versions sidecar import, the
    handler must upsert memory_branches with the head version_id
    per (memory_id, branch). The trigger normally does this on
    memory INSERT but is suppressed during CHARON imports.

    Verify by checking that an INSERT INTO memory_branches was
    executed for each imported memory_id."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            # _restore_memory_branches issues a DISTINCT ON SELECT
            # against memory_versions — return the v1 row we'd expect
            # post-import.
            "SELECT DISTINCT ON (memory_id, branch)": [
                {
                    "memory_id": "mem_alice1",
                    "branch": "main",
                    "head_version_id": "11111111-1111-1111-1111-111111111111",
                },
            ],
            # Post-import v1 verification needs to find the imported memory.
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[_mv_sidecar_entry()],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_imported.get("memory_versions") == 1
    # memory_branches UPSERT must have been executed
    branch_inserts = [e for e in conn.executes if "INSERT INTO memory_branches" in e[0]]
    assert (
        len(branch_inserts) == 1
    ), f"expected one memory_branches UPSERT, got {len(branch_inserts)}: {[e[0][:60] for e in conn.executes]}"
    args = branch_inserts[0][1]
    assert "mem_alice1" in args
    assert "main" in args


def test_import_post_verification_rolls_back_when_memory_unversioned(monkeypatch):
    """Codex review #3: even with full pre-coverage, a per-row
    failure in memory_versions sidecar (e.g. allowlist rejection or
    UUID format error) can leave a memory committed without v1
    under trigger suppression. Post-import verification must SELECT
    memory_versions and rollback if any imported memory is uncovered."""
    conn = _Conn(
        routed_rows={
            # Allowlist returns the memory under a DIFFERENT owner so the
            # sidecar entry's allowlist check fails — the memory record
            # itself still inserts (the records loop runs first).
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_alice1", owner_id="charlie", namespace="charlie-ns"),
            ],
            # Post-verification SELECT: memory exists in DB...
            # but coverage SELECT returns NOTHING — uncovered.
            "SELECT DISTINCT memory_id FROM memory_versions": [],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[_mv_sidecar_entry()],
    )
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_root(),
            )
        )
    assert exc.value.status_code == 500
    # Round-7 fix: failed memory_versions for an inserted record is
    # caught by the all-or-nothing check, NOT only by the post-
    # verification SELECT. Either path satisfies the integrity
    # contract; check the unifying property: "rolled back".
    # Round-14 fix: id is the derived caller-scoped hash for non-root.
    assert "rolled back" in exc.value.detail
    assert "mem_alice1" in exc.value.detail


def test_import_post_verification_ignores_pre_existing_uncovered_memories(monkeypatch):
    """Codex review #4: post-verification must scope to records THIS
    request actually INSERTed, not the full envelope.records list.
    Otherwise a pre-existing memory with no v1 history (which
    this transaction did not create) could roll back an unrelated
    import. _DupeConn returns INSERT 0 0 for everything → nothing
    new was inserted → no post-verification rollback even though
    the coverage SELECT comes back empty."""

    class _DupeConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            return "INSERT 0 0"

    # Round-23: ON CONFLICT skip path now verifies existing row
    # matches the envelope. Seed the matching row so the test's
    # idempotent re-import flow still works.
    mv_entry = _mv_sidecar_entry()
    matching_existing = {
        "memory_id": mv_entry["record_id"],
        "owner_id": "alice",
        "namespace": "alice-ns",
        "version_num": mv_entry["version_num"],
        "content": mv_entry["content"],
        "commit_hash": mv_entry["commit_hash"],
        "parent_version_id": None,
        "branch": mv_entry["branch"],
        "merge_parents": None,
        "category": mv_entry.get("category"),
        "subcategory": mv_entry.get("subcategory"),
        "metadata": mv_entry.get("metadata") or {},
        "verbatim_content": mv_entry.get("verbatim_content"),
        "permission_mode": mv_entry.get("permission_mode") or 600,
        "source_model": mv_entry.get("source_model"),
        "source_provider": mv_entry.get("source_provider"),
        "source_session": mv_entry.get("source_session"),
        "source_agent": mv_entry.get("source_agent"),
        "snapshot_at": datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        "snapshot_by": mv_entry.get("snapshot_by"),
        "change_type": mv_entry.get("change_type") or "create",
    }
    conn = _DupeConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            # Coverage SELECT: returns empty (the pre-existing memory has
            # no v1). Without the inserted-set scope, this
            # would trigger the 500 rollback.
            "SELECT DISTINCT memory_id FROM memory_versions": [],
            "FROM memory_versions WHERE id = $1::uuid": [matching_existing],
            # Round-34 + Round-36: records-loop conflict-row
            # verification now selects all envelope-bound columns. Seed
            # a matching row across the full surface so the conflict-skip
            # branch treats the test's existing memory as authorized.
            "SELECT content, category, subcategory, metadata": [
                {
                    "id": "mem_alice1",
                    "group_id": None,
                    "archived_at": None,
                    "content": "body",
                    "category": "solutions",
                    "subcategory": None,
                    "metadata": {},
                    "quality_rating": 75,
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                    "permission_mode": 600,
                    "source_model": None,
                    "source_provider": None,
                    "source_session": None,
                    "source_agent": None,
                    "verbatim_content": None,
                    "created": None,
                    "updated": None,
                },
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[mv_entry],
    )
    # No HTTPException — conflict means we didn't insert, so verification skips.
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.imported == 0
    assert stats.skipped == 1
    # Sidecar imports still ran but landed under skipped-via-conflict
    # (the dupe conn returns INSERT 0 0 for everything).
    assert stats.sidecars_skipped.get("memory_versions") == 1


def test_topo_sort_handles_forked_branch(monkeypatch):
    """Codex round-9 finding: feature-branch v1 with parent on
    main vN. Lexicographic-on-branch sort would emit feature/v1
    before main/v(N-1)..vN, breaking the FK. Real topological
    sort emits parents before children regardless of branch."""
    main_v1 = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-000000000001",
        "version_num": 1,
        "branch": "main",
        "parent_version_id": None,
    }
    main_v2 = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-000000000002",
        "version_num": 2,
        "branch": "main",
        "parent_version_id": "00000000-0000-0000-0000-000000000001",
    }
    feature_v1 = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-000000000003",
        "version_num": 1,
        "branch": "feature",
        "parent_version_id": "00000000-0000-0000-0000-000000000002",
    }

    # Adversarial input order: feature_v1 first, then main_v2, then main_v1.
    sorted_entries = portability._topo_sort_versions([feature_v1, main_v2, main_v1])
    ids = [e["id"] for e in sorted_entries]
    # main_v1 must be first (no parent), main_v2 next (parent=main_v1),
    # feature_v1 last (parent=main_v2).
    assert ids == [
        "00000000-0000-0000-0000-000000000001",
        "00000000-0000-0000-0000-000000000002",
        "00000000-0000-0000-0000-000000000003",
    ], f"topo sort failed: {ids}"


def test_import_memory_versions_rejects_cross_tenant_parent(monkeypatch):
    """Codex round-11 finding: parent_version_id and merge_parents
    are FKs to memory_versions(id) but the DB FK only proves the
    UUID exists — not that it belongs to the same memory or tenant.
    An adversarial envelope can attach alice's child version to
    bob's parent UUID, creating a cross-tenant DAG edge that
    downstream /log traversal follows.

    Verify the import rejects such an entry without inserting."""
    foreign_parent_uuid = "ffffffff-ffff-ffff-ffff-ffffffffffff"
    # records=[] → no id remap → sidecars reference verbatim mem_alice1
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            # Parent UUID exists in DB but under bob's memory_id.
            "FROM memory_versions WHERE id = ANY": [
                {"id": foreign_parent_uuid, "memory_id": "mem_bob_secret", "owner_id": "bob", "namespace": "bob-ns"},
            ],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    bad = _mv_sidecar_entry()
    bad["parent_version_id"] = foreign_parent_uuid
    env = portability.MPFEnvelope(
        records=[],
        memory_versions=[bad],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_failed == {"memory_versions": 1}
    assert any(
        "foreign-tenant" in e or "foreign-record" in e for e in stats.errors
    ), f"expected cross-tenant parent rejection, got {stats.errors}"
    assert not any("INSERT INTO memory_versions" in e[0] for e in conn.executes)


def test_import_memory_versions_prefetches_all_parents_once(monkeypatch):
    """Large version sidecars must not query parent DB truth per entry."""
    parent_uuid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "FROM memory_versions WHERE id = ANY": [
                {
                    "id": parent_uuid,
                    "memory_id": "mem_alice1",
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                },
            ],
            # The parent is a live version.
            "$1::uuid AND deleted_at IS NULL": [{"memory_id": "mem_alice1"}],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    first = {
        **_mv_sidecar_entry(),
        "id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
        "version_num": 2,
        "parent_version_id": parent_uuid,
    }
    second = {
        **_mv_sidecar_entry(),
        "id": "cccccccc-cccc-cccc-cccc-cccccccccccc",
        "version_num": 3,
        "parent_version_id": parent_uuid,
    }
    env = portability.MPFEnvelope(records=[], memory_versions=[first, second])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )

    assert stats.sidecars_imported == {"memory_versions": 2}
    parent_fetches = [sql for sql, _ in conn.fetch_calls if "FROM memory_versions WHERE id = ANY" in sql]
    assert len(parent_fetches) == 1


def test_import_memory_versions_rejects_shadowed_parent(monkeypatch):
    """Codex round-12 finding: ON CONFLICT (id) DO NOTHING means
    an envelope-supplied 'parent' entry with a UUID that already
    exists in DB gets SKIPPED. If the adversary crafts a fake
    parent entry labeled with their own tenancy but using a
    known-foreign UUID, the conflict-skip path bypasses the
    in-envelope check and the child's FK resolves to the foreign
    DB row. DB-truth lookup is now authoritative — verify the
    shadow attack is rejected."""
    foreign_uuid = "ffffffff-ffff-ffff-ffff-ffffffffffff"
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            # Parent UUID exists in DB under bob — even though the
            # envelope's fake-parent entry claims it for alice.
            "FROM memory_versions WHERE id = ANY": [
                {"id": foreign_uuid, "memory_id": "mem_bob_secret", "owner_id": "bob", "namespace": "bob-ns"},
            ],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    # Adversary's envelope: a fake parent entry claiming alice's
    # tenancy with bob's UUID, plus a child entry pointing at it.
    fake_parent = {
        **_mv_sidecar_entry(),
        "id": foreign_uuid,
        "version_num": 1,
        "owner_id": "alice",
        "namespace": "alice-ns",
    }
    child = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-00000000000c",
        "version_num": 2,
        "parent_version_id": foreign_uuid,
    }
    env = portability.MPFEnvelope(
        records=[],
        memory_versions=[fake_parent, child],
    )
    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    # Both entries should fail: parent because DB-truth says
    # mem_bob_secret/bob, child because its parent UUID resolves
    # to bob's row.
    assert stats.sidecars_failed.get("memory_versions", 0) >= 1
    # No INSERT for the child (its parent validation rejected it).
    insert_args = [e[1] for e in conn.executes if "INSERT INTO memory_versions" in e[0] and child["id"] in e[1]]
    assert (
        insert_args == []
    ), f"child must not insert when its parent shadows a foreign UUID; found {len(insert_args)} INSERTs"


def test_import_rolls_back_when_inserted_memory_has_no_main_branch(monkeypatch):
    """Codex round-20 finding: INNER JOIN on memory_branches name='main'
    misses records that have NO main branch entirely. An envelope can
    ship memory_versions only on branch='feature', land it, and the
    INNER JOIN returns nothing — divergent stays empty, memory commits
    without any main-branch history. Verify the LEFT JOIN catches
    missing main."""
    derived_id = "mem_alice1"
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": derived_id},
            ],
            # head_check with LEFT JOIN: no main branch for derived_id,
            # so head_content is NULL. memory was just inserted, so
            # missing-main is fatal.
            "JOIN memory_branches b": [
                {"id": derived_id, "memory_content": "body", "head_content": None},
            ],
        }
    )
    _install(monkeypatch, conn)

    feature_only = _mv_sidecar_entry()
    feature_only["branch"] = "feature"
    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[feature_only],
    )
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_root(),
            )
        )
    assert exc.value.status_code == 500
    assert "no main-branch HEAD" in exc.value.detail


def test_import_rolls_back_existing_memory_dag_poisoning(monkeypatch):
    """Codex round-19 finding: round-18's HEAD-content check only
    ran on inserted_record_ids. A sidecar-only import against an
    EXISTING caller-owned memory can move that memory's HEAD to
    stale content while the live row stays unchanged. Verify the
    extended check catches this."""
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "SELECT DISTINCT ON (memory_id, branch)": [
                {
                    "memory_id": "mem_alice1",
                    "branch": "main",
                    "head_version_id": "11111111-1111-1111-1111-111111111111",
                },
            ],
            # head_check after the DAG-only sidecar lands: HEAD points
            # at stale "v0_OLD" but live memory.content is "current".
            "JOIN memory_branches b": [
                {"id": "mem_alice1", "memory_content": "current", "head_content": "v0_OLD_STALE"},
            ],
        }
    )
    _install(monkeypatch, conn)

    # Sidecar-only import (no records=). Targets pre-existing
    # mem_alice1 owned by alice.
    bad = _mv_sidecar_entry()
    bad["record_id"] = "mem_alice1"
    bad["content"] = "v0_OLD_STALE"
    env = portability.MPFEnvelope(records=[], memory_versions=[bad])

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_root(),
            )
        )
    assert exc.value.status_code == 500
    assert "diverges" in exc.value.detail


def test_import_rolls_back_when_memory_content_diverges_from_head_version(monkeypatch):
    """Codex round-18 finding: an envelope can pass coverage by
    having SOME version for each record, but if the version's
    content differs from the live memories.content, /log and
    branch traversal report stale history. Verify the post-import
    head_check rolls back on divergence."""
    derived_id = "mem_alice1"
    conn = _Conn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row()],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": derived_id},
            ],
            "SELECT DISTINCT ON (memory_id, branch)": [
                {"memory_id": derived_id, "branch": "main", "head_version_id": "11111111-1111-1111-1111-111111111111"},
            ],
            # head_check: memories.content="body", but version
            # head_content is something else — mismatch.
            "JOIN memory_branches b": [
                {"id": derived_id, "memory_content": "body", "head_content": "STALE_OLDER_VERSION"},
            ],
        }
    )
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1", content="body")],
        memory_versions=[_mv_sidecar_entry()],
    )
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=True,
                user=_root(),
            )
        )
    assert exc.value.status_code == 500
    assert "diverges" in exc.value.detail
    assert "rolled back" in exc.value.detail


def test_import_non_root_memory_versions_sidecar_rejected_403(monkeypatch):
    """CHARON v0.2 architectural restriction (Codex Path B): the
    trigger-suppressed memory_versions sidecar import path is only
    available under root + preserve_owner=true. Non-root callers
    submitting a memory_versions sidecar get a 403 with a pointer
    to the documented --preserve-metadata path. Closes the entire
    round-16-through-24 class of stale-state findings structurally.
    """
    conn = _Conn()
    _install(monkeypatch, conn)

    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_alice1")],
        memory_versions=[_mv_sidecar_entry()],
    )
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.import_memories(
                envelope=env,
                preserve_owner=False,
                user=_alice(),
            )
        )
    assert exc.value.status_code == 403
    assert "memory_versions sidecar" in exc.value.detail
    assert "preserve_owner=true" in exc.value.detail
    assert "--preserve-metadata" in exc.value.detail
    # No INSERT executed — rejected before opening the transaction.
    assert not any("INSERT INTO memory_versions" in e[0] for e in conn.executes)


def test_import_non_root_record_id_is_caller_scoped_not_envelope_verbatim(monkeypatch):
    """Codex round-14 finding: a non-root caller could probe for
    foreign memory_ids via the records-loop's imported-vs-skipped
    response — POSTing a guessed id either inserts (id was new)
    or hits ON CONFLICT DO NOTHING (id existed). Different counts
    leak existence.

    Fix: under non-root, the envelope's record.id is rewritten to
    a deterministic caller-scoped hash. Foreign-id collisions
    can't happen because every caller's id space is disjoint.
    Verify the actually-inserted id is the derived hash, not
    the envelope-supplied 'mem_bob_secret'."""
    captured: list = []

    class _CaptureConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            captured.append((sql, args))
            return "INSERT 0 1"

    conn = _CaptureConn()
    _install(monkeypatch, conn)

    # Adversary submits envelope with bob's id.
    env = portability.MPFEnvelope(
        records=[_memory_record(id="mem_bob_secret", content="payload")],
    )
    asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )
    insert = next(e for e in captured if "INSERT INTO memories" in e[0])
    args = insert[1]
    # The id stored MUST be the derived hash, NOT bob's id.
    assert args[0].startswith("mem_mif_"), f"non-root insert must use derived id; got {args[0]!r}"
    assert (
        "mem_bob_secret" not in args
    ), f"non-root insert must NOT use envelope id verbatim; args contained 'mem_bob_secret'"


def test_import_non_root_cannot_probe_foreign_memory_ids(monkeypatch):
    """Codex round-13 finding: a non-root caller submits a sidecar
    referencing a guessed `mem_bob_secret` and uses the rejection
    message to learn whether the id exists and who owns it.

    With the scoped allowlist SELECT + unified rejection message,
    foreign ids are indistinguishable from nonexistent ids from
    the caller's POV — both surface as 'not in caller-owned
    memory id set'."""

    captured_sql: list = []

    class _CaptureConn(_Conn):
        async def fetch(self, sql, *args):
            captured_sql.append((sql, args))
            return await super().fetch(sql, *args)

    # Allowlist: scoped to alice. Even though mem_bob_secret
    # exists in DB under bob, the scoped query returns nothing.
    conn = _CaptureConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [],
        }
    )
    _install(monkeypatch, conn)

    bad = _kg_sidecar_entry(id="kg_probe")
    bad["memory_id"] = "mem_bob_secret"
    env = portability.MPFEnvelope(records=[], kg_triples=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=False,
            user=_alice(),
        )
    )

    # Allowlist SELECT must include alice's tenancy filter, NOT
    # an unscoped lookup.
    allowlist_sql = next(s for s, _ in captured_sql if "FROM memories WHERE id = ANY" in s)
    assert "owner_id" in allowlist_sql, f"allowlist SELECT must scope by owner_id; got: {allowlist_sql}"

    # Error must be the generic "not in caller-owned" form.
    # The caller-supplied memory_id echoes back (fine — it's their
    # own input); what must NOT leak is the actual OWNER of the
    # foreign memory or the language "belongs to owner X".
    assert stats.sidecars_failed == {"kg_triples": 1}
    err = stats.errors[0]
    assert "not in caller-owned" in err
    assert "belongs to owner" not in err
    assert "bob-ns" not in err  # no namespace leak either


def test_topo_sort_treats_external_parents_as_roots(monkeypatch):
    """If parent_version_id points at a UUID that's NOT in the
    envelope (parent already in DB), the entry is a root from
    this envelope's POV."""
    orphan = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-000000000abc",
        "version_num": 5,
        "parent_version_id": "00000000-0000-0000-0000-000000099999",
    }  # not in envelope
    sorted_entries = portability._topo_sort_versions([orphan])
    assert len(sorted_entries) == 1
    assert sorted_entries[0]["id"] == orphan["id"]


def test_topo_sort_rejects_duplicate_version_ids(monkeypatch):
    """Round-N finding: a duplicate id in the memory_versions sidecar
    used to silently overwrite the earlier entry in the by_id
    dictionary, so one authoritative history entry disappeared before
    validation. The function must fail closed instead."""
    entry_a = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-0000000000aa",
        "version_num": 1,
        "content": "earlier authoritative content",
    }
    entry_b = {
        **_mv_sidecar_entry(),
        "id": "00000000-0000-0000-0000-0000000000aa",  # same id
        "version_num": 2,
        "content": "later content (would silently overwrite)",
    }
    import pytest as _pytest

    with _pytest.raises(ValueError, match="duplicate"):
        portability._topo_sort_versions([entry_a, entry_b])


def test_import_memory_versions_handles_v2_before_v1(monkeypatch):
    """Codex round-8 finding: parent_version_id is a self-referential
    FK. If a child version arrives in the envelope before its parent,
    the FK check fails — but a friendly export ought to be order-
    independent. Sort the sidecar by (memory_id, branch, version_num)
    on import so v1 always lands before v2 regardless of envelope
    order."""
    seen_inserts: list = []

    class _OrderTrackingConn(_Conn):
        async def execute(self, sql, *args):
            self.executes.append((sql, args))
            if "INSERT INTO memory_versions" in sql:
                # version_num is positional arg #3 in the INSERT
                seen_inserts.append(args[2])
            return "INSERT 0 1"

    # records=[] → no id remap → sidecars reference verbatim mem_alice1
    conn = _OrderTrackingConn(
        routed_rows={
            "FROM memories WHERE id = ANY": [_allowlist_row(memory_id="mem_alice1")],
            "SELECT DISTINCT memory_id FROM memory_versions": [
                {"memory_id": "mem_alice1"},
            ],
        }
    )
    _install(monkeypatch, conn)

    # Envelope deliberately has v2 BEFORE v1 — adversarial order.
    v2 = {**_mv_sidecar_entry(), "id": "00000000-0000-0000-0000-00000000000b", "version_num": 2}
    v1 = {**_mv_sidecar_entry(), "id": "00000000-0000-0000-0000-00000000000a", "version_num": 1}
    env = portability.MPFEnvelope(
        records=[],
        memory_versions=[v2, v1],
    )
    asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    # The import sort must have flipped them: v1 inserted first, then v2.
    assert seen_inserts == [1, 2], f"expected version_num inserts in [1, 2] order; got {seen_inserts}"


def test_import_branch_restore_skips_rejected_record_ids(monkeypatch):
    """Codex review #3: if a memory_versions sidecar entry is
    rejected by the allowlist gate, _restore_memory_branches must
    NOT issue an UPSERT for that record_id — even if the underlying
    DB has prior versions for it. Otherwise an adversarial envelope
    could trigger writes against another tenant's memory_branches."""
    conn = _Conn(
        routed_rows={
            # Allowlist: the only memory we know about is owned by bob,
            # so alice's sidecar entry referencing mem_bob_secret will
            # fail the allowlist check.
            "FROM memories WHERE id = ANY": [
                _allowlist_row(memory_id="mem_bob_secret", owner_id="bob", namespace="bob-ns"),
            ],
            # Post-verification: alice's records loop didn't insert
            # anything (no records in envelope), so this returns empty.
            "SELECT DISTINCT memory_id FROM memory_versions": [],
            # Branch restore would issue a SELECT DISTINCT ON if called.
            "SELECT DISTINCT ON (memory_id, branch)": [
                {
                    "memory_id": "mem_bob_secret",
                    "branch": "main",
                    "head_version_id": "ffffffff-ffff-ffff-ffff-ffffffffffff",
                },
            ],
        }
    )
    _install(monkeypatch, conn)

    bad = _mv_sidecar_entry()
    bad["record_id"] = "mem_bob_secret"
    env = portability.MPFEnvelope(records=[], memory_versions=[bad])

    stats = asyncio.run(
        portability.import_memories(
            envelope=env,
            preserve_owner=True,
            user=_root(),
        )
    )
    assert stats.sidecars_failed == {"memory_versions": 1}
    # The rejected entry must NOT have driven a memory_branches UPSERT.
    branch_inserts = [e for e in conn.executes if "INSERT INTO memory_branches" in e[0]]
    assert branch_inserts == [], (
        f"expected no memory_branches UPSERT for rejected entry; "
        f"got {len(branch_inserts)}: {[e[0][:60] for e in branch_inserts]}"
    )


def test_export_default_excludes_vault_and_redacts_credential_content(monkeypatch):
    """Default /v1/export is not a secret backup surface.

    Even for root, include_secrets defaults false: the SQL excludes the vault
    namespace and any credential-shaped incidental content is redacted before
    it leaves in the MPF payload.
    """
    row = _memory_row(
        owner_id="admin",
        namespace="ops",
        content="rotate API_TOKEN=abcdefgh1234 before deploy",
    )
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            user=_root(),
        )
    )

    sql, args = conn.fetch_calls[-1]
    assert "namespace <>" in sql
    assert "vault" in args
    assert env.includes_secrets is None
    assert env.records[0].payload["content"] == "rotate API_TOKEN=[REDACTED] before deploy"


def test_export_default_redacts_user_controlled_source_fields(monkeypatch):
    row = _memory_row(content="normal operational note")
    row.update(
        {
            "category": "category API_TOKEN=abcdefgh1234",
            "subcategory": "subcategory API_TOKEN=abcdefgh1234",
            "source_model": "model sk-proj-abcdefghijklmnopqrstuvwxyz",
            "source_provider": "provider API_TOKEN=abcdefgh1234",
            "source_session": "session secret=abcdefgh1234",
            "source_agent": "agent xoxb-1234567890abcdefghij",
        }
    )
    conn = _Conn(rows=[row])
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=False,
            mpf_version="0.2",
            user=_alice(),
        )
    )

    payload = env.records[0].payload
    assert payload["category"] == "category API_TOKEN=[REDACTED]"
    assert payload["subcategory"] == "subcategory API_TOKEN=[REDACTED]"
    assert payload["source_model"] == "model [REDACTED]"
    assert payload["source_provider"] == "provider API_TOKEN=[REDACTED]"
    assert payload["source_session"] == "session secret=[REDACTED]"
    assert payload["source_agent"] == "agent [REDACTED]"
    assert env.records[0].provenance["wasGeneratedBy"]["id"] == ("session secret=[REDACTED]")
    exported = str(
        {
            "payload": env.records[0].payload,
            "provenance": env.records[0].provenance,
        }
    )
    assert "abcdefgh1234" not in exported
    assert "sk-proj-abcdefghijklmnopqrstuvwxyz" not in exported
    assert "xoxb-1234567890abcdefghij" not in exported


def test_export_v02_deletion_log_redacts_reason_and_source(monkeypatch):
    when = datetime(2026, 1, 3, tzinfo=timezone.utc)
    conn = _Conn(
        rows=[_memory_row()],
        routed_rows={
            "FROM kg_triples": [],
            "FROM memory_versions": [],
            "FROM memory_compressed_variants": [],
            "SELECT now() AS now": [{"now": when}],
            "FROM deletion_log": [
                {
                    "id": "11111111-1111-1111-1111-111111111111",
                    "memory_id": "mem_deleted",
                    "content_hash": "tombstone-hash",
                    "owner_id": "alice",
                    "namespace": "alice-ns",
                    "requested_by": "alice",
                    "requested_at": when,
                    "executed_at": when,
                    "request_kind": "delete",
                    "reason": "cleanup API_TOKEN=abcdefgh1234",
                    "source": ["cli", "source token=abcdefgh1234"],
                },
            ],
        },
    )
    _install(monkeypatch, conn)

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            mpf_version="0.2",
            user=_alice(),
        )
    )

    entry = env.deletion_log[0]
    assert entry["reason"] == "cleanup API_TOKEN=[REDACTED]"
    assert entry["metadata"]["_mnemos_source"] == [
        "cli",
        "source token=[REDACTED]",
    ]
    assert "abcdefgh1234" not in str(env.deletion_log)


def test_export_non_root_include_secrets_rejected_before_db(monkeypatch):
    conn = _Conn(rows=[])
    _install(monkeypatch, conn)

    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            portability.export_memories(
                category=None,
                limit=1000,
                offset=0,
                owner_id=None,
                namespace=None,
                include_sidecars=False,
                include_secrets=True,
                user=_alice(),
            )
        )

    assert exc.value.status_code == 403
    assert "include_secrets requires root" in exc.value.detail
    assert not conn.fetch_calls


def test_export_root_include_secrets_includes_vault_plaintext_and_marks(
    monkeypatch,
    caplog,
):
    vault_row = _memory_row(
        id="vault_1",
        owner_id="alice",
        namespace="vault",
        content="API_TOKEN=abcdefgh1234",
    )
    conn = _Conn(rows=[vault_row])
    _install(monkeypatch, conn)
    caplog.set_level("WARNING", logger="mnemos.domain.portability.export")

    env = asyncio.run(
        portability.export_memories(
            category=None,
            limit=1000,
            offset=0,
            owner_id="alice",
            namespace="vault",
            include_sidecars=False,
            include_secrets=True,
            user=_root(),
        )
    )

    sql, args = conn.fetch_calls[-1]
    assert "namespace <>" not in sql
    assert "vault" in args  # explicit target namespace, not exclusion param
    assert env.includes_secrets is True
    assert env.records[0].payload["namespace"] == "vault"
    assert env.records[0].payload["content"] == "API_TOKEN=abcdefgh1234"
    assert "root secret-inclusive MPF export requested" in caplog.text
    assert "user=admin" in caplog.text
