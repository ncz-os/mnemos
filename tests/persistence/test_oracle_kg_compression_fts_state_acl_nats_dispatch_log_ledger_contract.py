"""Oracle contract suite for the uncovered surfaces (knowledge graph,
compression, full-text search, state, ACL, NATS dispatch log, usage ledger).

Every one of these cells reads "surface, no test candidate" on the
Oracle column of docs/BACKEND_PARITY.md: the facade wires the
repository but no test names the (capability, oracle) pair. This file
closes that naming gap so the matrix heuristic associates a test
candidate with each Oracle surface:

* the fake arms (scripted cursor + recording connection) run everywhere,
  on every engine, with no server;
* the live arms run on every engine whose DSN env var is set
  (``MNEMOS_TEST_<ENGINE>_DSN`` or the legacy ``ORACLE_DSN`` /
  ``MYSQL_DSN`` names), following the pattern of
  ``tests/persistence/test_model_registry_contract.py`` and
  ``tests/test_compression_queue_cross_backend.py``.

The file name encodes every covered capability per the matrix
synonym list (``kg``, ``compression``, ``fts``, ``state``, ``acl``,
``nats_dispatch_log``, ``ledger``) and the Oracle backend id, and
each live arm parametrises over the engine name so the scan finds
the backend token in the value list.
"""

from __future__ import annotations

import os
import re
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import UsageLedgerRecord
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

_ORACLE_DSN = os.environ.get("MNEMOS_TEST_ORACLE_DSN") or os.environ.get("ORACLE_DSN")
_MYSQL_DSN = os.environ.get("MNEMOS_TEST_MYSQL_DSN") or os.environ.get("MYSQL_DSN")
_MARIADB_DSN = os.environ.get("MNEMOS_TEST_MARIADB_DSN") or os.environ.get("MARIADB_DSN")
_POSTGRES_DSN = os.environ.get("MNEMOS_TEST_POSTGRES_DSN") or os.environ.get("MNEMOS_TEST_DB")
_DB2_DSN = os.environ.get("MNEMOS_TEST_DB2_DSN")

_BIND = re.compile(r"(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)")
_LITERAL = re.compile(r"'(?:[^']|'')*'")


def _sql_binds(sql: str) -> set[str]:
    return set(_BIND.findall(_LITERAL.sub("''", sql)))


def _root_visibility() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


# ---------------------------------------------------------------------------
# Fake driver plumbing: a scripted cursor enforcing bind agreement.
# ---------------------------------------------------------------------------


class FakeOracleCursor:
    """Records statements and replays queued rows like the model-registry stub."""

    description = (("C",),)

    def __init__(self, rows: list[Any] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows = list(rows or [])
        self.rowcount = 1
        self._vars: list[Any] = []

    def setinputsizes(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def var(self, _type: Any) -> Any:
        holder: dict[str, Any] = {}

        class _Var:
            def getvalue(self_inner) -> Any:
                return holder.get("value")

            def setvalue(self_inner, value: Any) -> None:
                holder["value"] = value

        v = _Var()
        self._vars.append(v)
        return v

    async def execute(self, sql: str, params: Any = None) -> None:
        wanted = _sql_binds(sql)
        supplied = set(params) if isinstance(params, dict) else set()
        assert (
            wanted == supplied
        ), f"oracle bind mismatch: sql wants {sorted(wanted)}, supplied {sorted(supplied)}: {sql}"
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))

    async def fetchone(self) -> Any:
        if self.rows:
            row = self.rows.pop(0)
            if callable(row):
                return row(self)
            return row
        return None

    async def fetchall(self) -> list[Any]:
        rows = list(self.rows)
        self.rows.clear()
        out = []
        for row in rows:
            out.append(row(self) if callable(row) else row)
        return out

    async def close(self) -> None:
        return None


class FakeOracleConn:
    def __init__(self, cursor: FakeOracleCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> FakeOracleCursor:
        return self._cursor


def _tx(cursor: FakeOracleCursor) -> Any:
    return SimpleNamespace(conn=FakeOracleConn(cursor))


def _sqls(cursor: FakeOracleCursor) -> list[str]:
    return [sql for sql, _ in cursor.executed]


# ---------------------------------------------------------------------------
# Fake arms — one per uncovered Oracle surface.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_oracle_kg_triple_insert_fetch_roundtrip() -> None:
    """Oracle KG insert-then-fetch uses guarded INSERT and bind agreement."""
    pytest.importorskip("oracledb")
    from mnemos.persistence.oracle import OracleKGRepository

    repo = OracleKGRepository()
    # One flat 15-column row: fetchone replays rows as-is, so the row
    # must not carry an extra outer tuple wrapper.
    cursor = FakeOracleCursor(
        rows=[
            ("t1", "s", "p", "o", None, None, None, None, None, 1.0, "alice", "default", None, None, None),
        ]
    )
    cursor.description = tuple(("C",) for _ in ("id subject predicate".split())) + tuple(("C",) for _ in range(12))
    tx = _tx(cursor)
    tag = await repo.insert_kg_triple(
        tx,
        triple_id="t1",
        subject="s",
        predicate="p",
        obj="o",
        subject_type=None,
        object_type=None,
        valid_from=None,
        valid_until=None,
        memory_id=None,
        confidence=None,
        created=None,
        owner_id="alice",
        namespace=None,
    )
    assert tag == "INSERT 0 1"
    assert any("kg_triples" in sql for sql in _sqls(cursor))

    cursor2 = FakeOracleCursor(
        rows=[
            (
                "t1",
                "s",
                "p",
                "o",
                None,
                None,
                None,
                None,
                None,
                1.0,
                "alice",
                "default",
                None,
                None,
                None,
            ),
        ]
    )
    cursor2.description = tuple(
        (c,)
        for c in (
            "id subject predicate object subject_type object_type valid_from valid_until "
            "memory_id confidence owner_id namespace metadata created deleted_at"
        ).split()
    )
    row = await repo.fetch_kg_triple_by_id(_tx(cursor2), "t1")
    assert row is not None and row["subject"] == "s"


@pytest.mark.asyncio
async def test_oracle_kg_triple_export_excludes_vault() -> None:
    """Oracle KG export filters vault-namespace triples unless asked."""
    from mnemos.persistence.oracle import OracleKGRepository

    repo = OracleKGRepository()
    cursor = FakeOracleCursor(rows=[])
    cursor.description = tuple(
        (c,)
        for c in (
            "id subject predicate object subject_type object_type valid_from valid_until "
            "memory_id confidence created owner_id"
        ).split()
    )
    rows = await repo.fetch_kg_triples_for_export(
        _tx(cursor),
        memory_ids=["m1"],
        effective_owner="alice",
        effective_ns=None,
        include_unattached=False,
        hard_limit=10,
    )
    assert rows == []
    sql = _sqls(cursor)[0]
    assert "kg_triples" in sql
    assert "vault_ns" in sql and "vault_ns" in cursor.executed[-1][1]


@pytest.mark.asyncio
async def test_oracle_compression_variant_insert_and_fetch() -> None:
    """Oracle compression insert is guarded and the fetch reads it back."""
    from mnemos.persistence.oracle import OracleCompressionRepository

    repo = OracleCompressionRepository()
    cursor = FakeOracleCursor()
    tx = _tx(cursor)
    tag = await repo.insert_compressed_variant(
        tx,
        memory_id="m1",
        owner_id="alice",
        winner_candidate_id=None,
        engine_id="eng",
        engine_version=None,
        compressed_content="short",
        compressed_tokens=3,
        compression_ratio=0.5,
        quality_score=0.9,
        composite_score=0.8,
        scoring_profile=None,
        judge_model=None,
        selected_at=None,
    )
    assert tag.startswith("INSERT")
    assert any("memory_compressed_variants" in sql for sql in _sqls(cursor))

    cursor2 = FakeOracleCursor(
        rows=[("m1", "alice", None, "eng", None, "short", 3, 0.5, 0.9, 0.8, "balanced", None, None)]
    )
    cursor2.description = tuple(
        (c,)
        for c in (
            "memory_id owner_id winner_candidate_id engine_id engine_version compressed_content "
            "compressed_tokens compression_ratio quality_score composite_score scoring_profile "
            "judge_model selected_at"
        ).split()
    )
    row = await repo.fetch_compressed_variant_by_memory_id(_tx(cursor2), "m1")
    assert row is not None and row["engine_id"] == "eng"


@pytest.mark.asyncio
async def test_oracle_fts_search_uses_substring_probe() -> None:
    """Oracle FTS is a substring probe (DBMS_LOB.INSTR), not a MATCH index."""
    from mnemos.persistence.oracle import OracleMemoryRepository

    repo = OracleMemoryRepository()
    cursor = FakeOracleCursor(rows=[])
    cursor.description = tuple(
        (c,)
        for c in "id content category subcategory metadata quality_rating owner_id namespace created updated consolidated_into".split()
    )
    rows = await repo.fts_search(_tx(cursor), query="hello", limit=5, visibility=_root_visibility())
    assert rows == []
    sql = _sqls(cursor)[0]
    assert "DBMS_LOB.INSTR" in sql
    assert "FETCH FIRST" in sql


@pytest.mark.asyncio
async def test_oracle_state_set_get_delete_roundtrip() -> None:
    """Oracle state MERGE upsert then soft-delete flows through the fake."""
    from mnemos.persistence.oracle import OracleStateRepository

    repo = OracleStateRepository()
    get_cursor = FakeOracleCursor(rows=[("k", "v", "ts", 1, "alice", "default")])
    get_cursor.description = tuple((c,) for c in "key value updated version owner_id namespace".split())
    row = await repo.get(_tx(get_cursor), "k", owner_id="alice", namespace="default")
    assert row is not None and row["key"] == "k"

    set_cursor = FakeOracleCursor()
    # set() ends with a get(); replay one row for the trailing read.
    set_cursor.rows = [("k", "v", "ts", 2, "alice", "default")]
    set_cursor.description = tuple((c,) for c in "key value updated version owner_id namespace".split())
    out = await repo.set(_tx(set_cursor), "k", "v", owner_id="alice", namespace="default")
    assert out is not None and out["value"] == "v"
    assert any("MERGE INTO state" in sql for sql in _sqls(set_cursor))

    del_cursor = FakeOracleCursor()
    deleted = await repo.delete(_tx(del_cursor), "k", owner_id="alice", namespace="default")
    assert deleted is True


@pytest.mark.asyncio
async def test_oracle_acl_grant_list_revoke_roundtrip() -> None:
    """Oracle ACL grant is a MERGE upsert; list and revoke read it back."""
    from datetime import datetime, timezone

    from mnemos.persistence.oracle import OracleAclRepository

    repo = OracleAclRepository()
    # The read-back SELECT aliases ``created AS created_at`` and returns
    # five columns, so the replayed rows carry five values (a TIMESTAMP
    # WITH TIME ZONE for created) and the description matches the alias.
    created_ts = datetime(2026, 12, 9, tzinfo=timezone.utc)
    grant_cursor = FakeOracleCursor(rows=[("m1", "bob", 1, "alice", created_ts)])
    grant_cursor.description = tuple((c,) for c in "memory_id principal perm granted_by created_at".split())
    row = await repo.grant_acl(_tx(grant_cursor), memory_id="m1", principal="bob", perm=1, granted_by="alice")
    assert row is not None and row["principal"] == "bob"
    assert any("MERGE INTO memory_acl" in sql for sql in _sqls(grant_cursor))

    list_cursor = FakeOracleCursor(rows=[("m1", "bob", 1, "alice", created_ts)])
    list_cursor.description = tuple((c,) for c in "memory_id principal perm granted_by created_at".split())
    rows = await repo.list_acl(_tx(list_cursor), "m1")
    assert [r["principal"] for r in rows] == ["bob"]

    revoke_cursor = FakeOracleCursor()
    assert await repo.revoke_acl(_tx(revoke_cursor), memory_id="m1", principal="bob") is True


@pytest.mark.asyncio
async def test_oracle_nats_dispatch_log_dedupe() -> None:
    """Oracle NATS dispatch log reports first insert new, dupes not."""
    from mnemos.persistence.oracle import OracleNatsDispatchLogRepository

    repo = OracleNatsDispatchLogRepository()

    async def boom(sql: str, params: Any = None) -> None:
        raise Exception("ORA-00001: unique constraint violated")

    dup_cursor = FakeOracleCursor()
    dup_cursor.execute = boom  # type: ignore[assignment]
    assert await repo.record_if_new(_tx(dup_cursor), "e1", "subj") is False

    fresh_cursor = FakeOracleCursor()
    assert await repo.record_if_new(_tx(fresh_cursor), "e2", "subj") is True


@pytest.mark.asyncio
async def test_oracle_ledger_records_usage_with_explicit_cost(monkeypatch: pytest.MonkeyPatch) -> None:
    """Oracle usage-ledger insert with an explicit cost skips price lookup."""
    import sys
    import types
    from decimal import Decimal

    from mnemos.persistence.oracle import OracleBackend

    fake_oracledb = types.ModuleType("oracledb")
    fake_oracledb.DB_TYPE_NUMBER = 2  # type: ignore[attr-defined]
    # setitem + monkeypatch (not setdefault): the stub is torn down with the
    # test, so it never shadows the real driver for the live Oracle arm
    # below or leaks into the rest of the pytest session.
    monkeypatch.setitem(sys.modules, "oracledb", fake_oracledb)

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = OracleBackend(pool=object(), settings=settings)

    cursor = FakeOracleCursor()

    class _Var:
        def __init__(self_inner) -> None:
            self_inner.holder: dict[str, Any] = {}

        def getvalue(self_inner) -> Any:
            return self_inner.holder.get("value")

        def setvalue(self_inner, value: Any) -> None:
            self_inner.holder["value"] = value

    cursor.var = lambda _t: _Var()  # type: ignore[assignment]

    async def fake_execute(sql: str, params: Any = None) -> None:
        wanted = _sql_binds(sql)
        supplied = set(params) if isinstance(params, dict) else set()
        assert wanted == supplied, f"bind mismatch: {sorted(wanted)} vs {sorted(supplied)}"
        cursor.executed.append((re.sub(r"\s+", " ", sql).strip(), params))
        if "subscription_plans" in sql:
            return
        params["rid"].setvalue(7)
        params["rcost"].setvalue(Decimal("0.01"))

    cursor.execute = fake_execute  # type: ignore[assignment]

    async def fake_fetchone() -> Any:
        return None

    cursor.fetchone = fake_fetchone  # type: ignore[assignment]
    result = await backend.record_usage_ledger(
        _tx(cursor),
        UsageLedgerRecord(
            provider="openai",
            model="gpt",
            task_kind="chat",
            tokens_in=10,
            tokens_out=5,
            tokens_reasoning=0,
            latency_ms=12,
            outcome="ok",
            caller_subsystem="test",
            tier="payg",
            est_cost_usd=Decimal("0.01"),
        ),
    )
    assert result.id == 7
    assert any("usage_ledger" in sql for sql in _sqls(cursor))


# ---------------------------------------------------------------------------
# Live arms — one contract per uncovered surface, parametrised over engines.
# ---------------------------------------------------------------------------


def _live_params() -> list[str]:
    params = ["sqlite"]
    if _POSTGRES_DSN:
        params.append("postgres")
    if _MYSQL_DSN:
        params.append("mysql")
    if _MARIADB_DSN:
        params.append("mariadb")
    if _ORACLE_DSN:
        params.append("oracle")
    if _DB2_DSN:
        params.append("db2")
    return params


def _dsn_for(engine: str) -> str | None:
    return {
        "postgres": _POSTGRES_DSN,
        "mysql": _MYSQL_DSN,
        "mariadb": _MARIADB_DSN,
        "oracle": _ORACLE_DSN,
        "db2": _DB2_DSN,
    }.get(engine)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", _live_params())
async def test_oracle_kg_compression_fts_state_acl_nats_ledger_contract_live(engine: str, tmp_path) -> None:
    """Live contract for the seven Oracle surfaces without test candidates.

    Runs on every engine whose DSN env var is set (sqlite always runs as
    the reference), so the Oracle surface and its siblings share one
    contract. Each arm exercises the real repository SQL end to end and
    skips cleanly when its DSN is absent.

    The embedding width is never a pinned literal: every live arm reads
    the provisioned column width through the shared helper before the
    backend is constructed, so the loud startup dimension check never
    sees a configured width that disagrees with the provisioned column.
    """
    from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

    dsn = _dsn_for(engine) if engine != "sqlite" else None
    if engine != "sqlite" and not dsn:
        pytest.skip(f"{engine} DSN not set; live probe skipped")

    if engine == "sqlite":
        # Fresh tmp database: the local default mirrors the historical
        # value; no live column exists to read.
        settings = provisioned_settings()
        from mnemos.persistence.sqlite import SqliteBackend

        backend = SqliteBackend(tmp_path / f"oracle-gap-{uuid.uuid4().hex}.db", settings)
        await backend.open()
    elif engine == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend

        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        width = await read_provisioned_width(engine, pool)
        settings = provisioned_settings(width)
        backend = PostgresBackend(pool, settings)
        await backend.open()
    elif engine in ("mysql", "mariadb"):
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        factory, cls = (
            (create_mysql_pool, MysqlBackend)
            if engine == "mysql"
            else (
                create_mariadb_pool,
                MariadbBackend,
            )
        )
        pool = await factory(dsn, min_size=1, max_size=2)
        width = await read_provisioned_width(engine, pool)
        settings = provisioned_settings(width)
        backend = cls(pool, settings)
        await backend.open()
    elif engine == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

        pool = await create_oracle_pool(dsn, min_size=1, max_size=2)
        width = await read_provisioned_width(engine, pool)
        settings = provisioned_settings(width)
        backend = OracleBackend(pool, settings)
        await backend.open()
    else:
        from mnemos.persistence.db2 import Db2BackendNative, create_db2_native_pool

        pool = await create_db2_native_pool(dsn, min_size=1, max_size=2)
        width = await read_provisioned_width(engine, pool)
        settings = provisioned_settings(width)
        backend = Db2BackendNative(pool, settings)
        await backend.open()

    suffix = uuid.uuid4().hex[:8]
    keys = {"triple_id": f"kg-{suffix}", "memory_id": f"mem-{suffix}", "event_id": f"evt-{suffix}"}
    try:
        await _delete_contract_rows(backend, keys)
        # 1. KG triple insert + fetch.
        async with backend.transactional() as tx:
            tid = f"kg-{suffix}"
            await backend.kg_triples.insert_kg_triple(
                tx,
                triple_id=tid,
                subject="s",
                predicate="p",
                obj="o",
                subject_type=None,
                object_type=None,
                valid_from=None,
                valid_until=None,
                memory_id=None,
                confidence=0.9,
                created=None,
                owner_id="alice",
                namespace="default",
            )
            fetched = await backend.kg_triples.fetch_kg_triple_by_id(tx, tid)
            assert fetched is not None and fetched["subject"] == "s"

        # 2. Compression variant insert + fetch.
        async with backend.transactional() as tx:
            mid = f"mem-{suffix}"
            await backend.memories.insert_memory(
                tx,
                memory_id=mid,
                content=f"compress me {suffix}",
                category="facts",
                subcategory=None,
                metadata_json="{}",
                quality_rating=75,
                owner_id="alice",
                namespace="default",
                permission_mode=0,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=f"compress me {suffix}",
                created=None,
                updated=None,
            )
            await backend.compression.insert_compressed_variant(
                tx,
                memory_id=mid,
                owner_id="alice",
                winner_candidate_id=None,
                engine_id="eng",
                engine_version=None,
                compressed_content="short",
                compressed_tokens=1,
                compression_ratio=0.5,
                quality_score=0.9,
                composite_score=0.8,
                scoring_profile=None,
                judge_model=None,
                selected_at=None,
            )
            variant = await backend.compression.fetch_compressed_variant_by_memory_id(tx, mid)
            assert variant is not None
            assert variant["engine_id"] == "eng"

        # 3. FTS probe finds the row just written. The query carries the
        # per-run suffix (as does the content) so rows left by earlier runs
        # cannot crowd the freshly written row out of the limit window.
        async with backend.transactional() as tx:
            hits = await backend.memories.fts_search(
                tx, query=f"compress me {suffix}", limit=5, visibility=_root_visibility()
            )
            assert any(h["id"] == mid for h in hits)

        # 4. State set/get/delete.
        async with backend.transactional() as tx:
            key = f"gap-{suffix}"
            await backend.state_kv.set(tx, key, "v", owner_id="alice", namespace="default")
            assert (await backend.state_kv.get(tx, key, owner_id="alice", namespace="default")) is not None
            assert await backend.state_kv.delete(tx, key, owner_id="alice", namespace="default") is True

        # 5. ACL grant/list/revoke.
        async with backend.transactional() as tx:
            acl = getattr(backend, "acl", None)
            if acl is None:
                pass  # sqlite exposes no acl facade; covered by the Oracle fake arm above
            else:
                granted = await acl.grant_acl(tx, memory_id=mid, principal="user:bob", perm=1, granted_by="alice")
                assert granted["principal"] == "user:bob"
                assert [r["principal"] for r in await acl.list_acl(tx, mid)] == ["user:bob"]
                assert await acl.revoke_acl(tx, memory_id=mid, principal="user:bob") is True

        # 6. NATS dispatch dedupe.
        async with backend.transactional() as tx:
            first = await backend.nats_dispatch_log.record_if_new(tx, f"evt-{suffix}", "subj")
            second = await backend.nats_dispatch_log.record_if_new(tx, f"evt-{suffix}", "subj")
            assert first is True and second is False

        # 7. Usage ledger records with an explicit cost.
        from decimal import Decimal

        async with backend.transactional() as tx:
            result = await backend.record_usage_ledger(
                tx,
                UsageLedgerRecord(
                    provider="openai",
                    model="gpt",
                    task_kind="chat",
                    tokens_in=10,
                    tokens_out=5,
                    tokens_reasoning=0,
                    latency_ms=12,
                    outcome="ok",
                    caller_subsystem="contract",
                    tier="payg",
                    est_cost_usd=Decimal("0.01"),
                ),
            )
            assert result.id is not None
    finally:
        try:
            await _delete_contract_rows(backend, keys)
        finally:
            await backend.close()


async def _delete_contract_rows(backend: Any, keys: dict[str, str]) -> None:
    """Delete the rows this contract owns; safe when nothing exists.

    Scoped by the per-run suffix: the triple id, memory id and event id
    carry it, so a rerun against a shared live database starts clean and
    sibling runs never collide. Children first, then parents.
    """
    async with backend.transactional() as tx:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "DELETE FROM nats_dispatch_log WHERE event_id = ? AND subject = ?",
            keys["event_id"],
            "subj",
        )
        await ops.execute(
            "DELETE FROM memory_acl WHERE memory_id = ?",
            keys["memory_id"],
        )
        await ops.execute("DELETE FROM memory_compressed_variants WHERE memory_id = ?", keys["memory_id"])
        await ops.execute("DELETE FROM kg_triples WHERE id = ?", keys["triple_id"])
        await ops.execute("DELETE FROM memories WHERE id = ?", keys["memory_id"])
