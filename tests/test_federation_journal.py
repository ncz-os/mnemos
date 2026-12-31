"""Real SQLite/PostgreSQL mutation, cursor and replay regressions."""

from datetime import datetime, timezone
import os
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit
import uuid

import pytest
import pytest_asyncio

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.domain.federation import _store_memories, _apply_withdrawal
from mnemos.api.routes.federation import _feed_item_from_row


async def _shared_schema_settings(engine, pool, monkeypatch):
    """Settings for an engine whose schema is shared, not a scratch database.

    Oracle and Db2 have no per-test database, so the width is the one the
    live column already has, with the fleet default for a new column.
    """
    from tests.persistence._embedding_dim import live_settings

    settings = await live_settings(engine, pool)
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(settings.database.embedding_dim))
    return settings


@pytest_asyncio.fixture(params=["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"])
async def backend(request, tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    if request.param == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        instance = SqliteBackend(tmp_path / "journal.db", settings)
        await instance.open()
        try:
            yield instance
        finally:
            await instance.close()
    elif request.param in {"mysql", "mariadb"}:
        dsn = os.getenv("MNEMOS_TEST_" + request.param.upper() + "_DSN")
        if not dsn:
            pytest.skip("set MNEMOS_TEST_" + request.param.upper() + "_DSN for live journal tests")
        import aiomysql
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

        parsed = urlsplit(dsn)
        name = "mnemos_journal_" + uuid.uuid4().hex[:16]
        admin = await aiomysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=parsed.username,
            password=parsed.password or "",
            autocommit=True,
        )
        instance = None
        try:
            async with admin.cursor() as cursor:
                await cursor.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
            factory, cls = (
                (create_mysql_pool, MysqlBackend) if request.param == "mysql" else (create_mariadb_pool, MariadbBackend)
            )
            pool = await factory(
                urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=4, settings=settings
            )
            instance = cls(pool, settings)
            await instance.open()
            yield instance
        finally:
            if instance is not None:
                await instance.close()
            async with admin.cursor() as cursor:
                await cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
            admin.close()
    elif request.param in {"oracle", "db2"}:
        # These DSNs must point at disposable, dedicated databases/schemas.
        # Require a second explicit opt-in before clearing their fixture data.
        dsn = os.getenv("MNEMOS_TEST_" + request.param.upper() + "_DSN")
        if not dsn or os.getenv("MNEMOS_TEST_ALLOW_RESET") != "1":
            pytest.skip("set a dedicated test DSN and MNEMOS_TEST_ALLOW_RESET=1")
        if request.param == "oracle":
            from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

            pool = await create_oracle_pool(dsn, min_size=1, max_size=4, settings=settings)
            settings = await _shared_schema_settings("oracle", pool, monkeypatch)
            instance = OracleBackend(pool, settings)
        else:
            from mnemos.persistence.db2 import Db2BackendNative, create_db2_native_pool

            pool = await create_db2_native_pool(dsn, min_size=1, max_size=4)
            settings = await _shared_schema_settings("db2", pool, monkeypatch)
            instance = Db2BackendNative(pool, settings)
        try:
            await instance.open()
            async with instance.transactional() as tx:
                ops = _Ops(tx, transaction_dialect(tx))
                # The suites that share this fixture count archive and audit
                # rows, so those tables start empty too.
                for table in (
                    "memory_audit_chain",
                    "memory_archive",
                    "memories",
                    "federation_changes",
                    "federation_receive_state",
                    "federation_peer_cursors",
                ):
                    await ops.execute("DELETE FROM " + table)
                await ops.execute("UPDATE federation_change_clock SET value = 0 WHERE id = 1")
            yield instance
        finally:
            await instance.close()
    else:
        dsn = os.getenv("MNEMOS_TEST_DB")
        if not dsn:
            pytest.skip("set MNEMOS_TEST_DB for real PostgreSQL journal tests")
        import asyncpg
        from mnemos.persistence.postgres import PostgresBackend

        name = "mnemos_journal_" + uuid.uuid4().hex[:16]
        admin = await asyncpg.connect(dsn)
        pool = None
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
            target = urlunsplit(urlsplit(dsn)._replace(path="/" + name))
            pool = await asyncpg.create_pool(target, min_size=1, max_size=4)
            instance = PostgresBackend(pool, settings)
            await instance.open()
            yield instance
        finally:
            if pool:
                await pool.close()
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            await admin.close()


async def _insert_tx(tx, mid="journal_one", namespace="A", mode=644, metadata="{}"):
    ops = _Ops(tx, transaction_dialect(tx))
    fields = ["id", "content", "category", "owner_id", "namespace", "permission_mode", "created", "updated"]
    values = [
        mid,
        "ordinary facts",
        "facts",
        "alice",
        namespace,
        mode,
        datetime(2020, 1, 1, tzinfo=timezone.utc),
        datetime(2020, 1, 1, tzinfo=timezone.utc),
    ]
    fields.append("metadata")
    values.append(metadata)
    # PostgreSQL generates content_hash; MySQL-family schemas require a value.
    if ops.dialect != "postgres":
        fields.append("content_hash")
        values.append("hash-" + mid)
    await ops.execute(
        "INSERT INTO memories(" + ",".join(fields) + ") VALUES (" + ",".join("?" for _ in fields) + ")", *values
    )


async def insert(backend, mid="journal_one", namespace="A", mode=644):
    async with backend.transactional() as tx:
        await _insert_tx(tx, mid, namespace, mode)


async def padded_vector(backend, tx, head):
    """``head`` zero-padded to the width of the backend's embedding column.

    The scratch databases are created 3 wide; a shared Oracle or Db2 schema
    keeps the width it was provisioned at.
    """
    width = await backend.memories.embedding_column_dim(tx) or len(head)
    return list(head) + [0.0] * (width - len(head))


async def mutate(backend, sql, *params):
    async with backend.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def feed(backend, cursor=None, namespaces=None, limit=100, include_embedding=False):
    async with backend.transactional() as tx:
        return await backend.federation.feed_query(
            tx,
            since_updated=cursor["cursor_updated"] if cursor else None,
            since_id=cursor["cursor_id"] if cursor else None,
            namespaces=namespaces or [],
            categories=[],
            limit=limit,
            prefer_compressed=False,
            include_embedding=include_embedding,
        )


@pytest.mark.asyncio
async def test_compressed_feed_and_recall_use_the_stored_copy_policy(backend):
    mid = "journal-variant"
    variant = "brief winter memo"
    metadata = '{"secret_redact_fields":{"content":[[0,8]],"compressed_content":[[0,5]]}}'
    verbatim = "A longer description with additional details for the record."
    async with backend.transactional() as tx:
        await _insert_tx(tx, mid=mid, metadata=metadata)
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("UPDATE memories SET verbatim_content = ? WHERE id = ?", verbatim, mid)
        status = await backend.compression.insert_compressed_variant(
            tx,
            memory_id=mid,
            owner_id="alice",
            winner_candidate_id=None,
            engine_id="test",
            engine_version="1",
            compressed_content=variant,
            compressed_tokens=3,
            compression_ratio=0.2,
            quality_score=1.0,
            composite_score=1.0,
            scoring_profile="balanced",
            judge_model=None,
            selected_at=None,
        )
        assert status == "INSERT 0 1"
    async with backend.transactional() as tx:
        rows = await backend.federation.feed_query(
            tx, since_updated=None, since_id=None, namespaces=["A"], categories=["facts"],
            limit=20, prefer_compressed=True,
        )
        row = next(row for row in rows if row["id"] == mid)
        assert row["stored_compressed_content"] is None
        assert row["compressed_content"] == variant
        item = _feed_item_from_row(row, include_compressed=True)
        assert item.content == "[REDACTED] facts"
        assert item.compressed_content == "[REDACTED]"
        assert item.verbatim_content == verbatim
        if transaction_dialect(tx) in {"sqlite", "postgres"}:
            context = await backend.memories.fetch_memory_context(tx, "ordinary", None)
            assert next(row for row in context if row["id"] == mid)["content"] == "[REDACTED]"


@pytest.mark.asyncio
async def test_incremental_soft_then_hard_delete_retains_revocation(backend):
    await insert(backend)
    first = (await feed(backend))[0]
    # Actual worker state transition: deleted_at changes without updated.
    await mutate(backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", "journal_one")
    soft = await feed(backend, first)
    assert len(soft) == 1 and soft[0]["type"] == "withdrawal"
    assert soft[0]["federation_sequence"] > first["federation_sequence"]
    await mutate(backend, "DELETE FROM memories WHERE id = ?", "journal_one")
    late = await feed(backend, first)
    assert late and all(row["type"] == "withdrawal" for row in late)
    assert all("content" not in row for row in late)


@pytest.mark.asyncio
async def test_namespace_move_revokes_old_scope_but_multi_scope_keeps_live(backend):
    await insert(backend)
    first = (await feed(backend, namespaces=["A"]))[0]
    await mutate(backend, "UPDATE memories SET namespace = ? WHERE id = ?", "B", "journal_one")
    assert (await feed(backend, first, ["A"]))[0]["type"] == "withdrawal"
    assert (await feed(backend, first, ["B"]))[0]["type"] is None
    assert (await feed(backend, first, ["A", "B"]))[0]["type"] is None
    await mutate(backend, "UPDATE memories SET namespace = ? WHERE id = ?", "vault", "journal_one")
    events = await feed(backend, first, ["A", "B"])
    assert all(row["type"] == "withdrawal" and row["namespace"] != "vault" for row in events)


@pytest.mark.asyncio
async def test_journal_cursor_handles_equal_timestamps_and_rollback(backend):
    await insert(backend)
    first = (await feed(backend))[0]
    for content in ("revision two", "revision three"):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = ?", content, "journal_one")
    second = (await feed(backend, first, limit=1))[0]
    third = (await feed(backend, second, limit=1))[0]
    assert second["cursor_id"] != third["cursor_id"]
    assert second["content"] == third["content"] == "revision three"
    assert await feed(backend, third) == []
    with pytest.raises(RuntimeError):
        async with backend.transactional() as tx:
            await _Ops(tx, transaction_dialect(tx)).execute("DELETE FROM memories WHERE id = ?", "journal_one")
            raise RuntimeError("rollback")
    assert await feed(backend, third) == []


def memory(seq, content="replica facts"):
    return {
        "id": "remote",
        "content": content,
        "category": "facts",
        "namespace": "A",
        "created": "2020-01-01T00:00:00Z",
        "updated": "2020-01-01T00:00:00Z",
        "federation_sequence": seq,
    }


@pytest.mark.asyncio
async def test_sequenced_replica_without_source_timestamps_gets_a_local_update_time(backend):
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for sequence, expected in ((1, (1, 0)), (2, (0, 1))):
            content = f"revision {sequence}"
            event = {"id": "remote", "content": content, "federation_sequence": sequence}
            assert await _store_memories(backend.federation, tx, "peer", [event]) == expected
            row = await ops.fetchone(
                "SELECT content, updated, federation_remote_updated FROM memories WHERE id = ?", "fed:peer:remote"
            )
            assert row["content"] == content
            assert row["updated"] is not None
            assert row["federation_remote_updated"] is None


@pytest.mark.asyncio
async def test_replica_with_null_source_category_keeps_its_revision(backend):
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for sequence, expected in ((1, (1, 0)), (2, (0, 1))):
            event = {
                "id": "remote", "content": f"revision {sequence}", "federation_sequence": sequence, "category": None,
            }
            assert await _store_memories(backend.federation, tx, "peer", [event]) == expected
            revision = await backend.federation.locked_replica_revision(tx, "peer", "remote")
            assert revision[-1]["last_sequence"] == sequence
            row = await ops.fetchone("SELECT category FROM memories WHERE id = ?", "fed:peer:remote")
            assert row["category"] in ("", None)


@pytest.mark.asyncio
async def test_receiver_rejects_stale_delete_and_resurrection_same_timestamp(backend):
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [memory(10)])
        assert (
            await _apply_withdrawal(
                backend.federation,
                tx,
                "peer",
                {
                    "id": "remote",
                    "withdrawn_at": "2020-01-01T00:00:00Z",
                    "federation_sequence": 9,
                },
            )
            == 0
        )
        await _store_memories(backend.federation, tx, "peer", [memory(11, "new revision same timestamp")])
        row = await _Ops(tx, transaction_dialect(tx)).fetchone(
            "SELECT content FROM memories WHERE id = ?", "fed:peer:remote"
        )
        content = row["content"]
        if hasattr(content, "read"):
            from mnemos.persistence.worker_lifecycle import _await

            content = await _await(content.read())
        assert content == "new revision same timestamp"
        assert (
            await _apply_withdrawal(
                backend.federation,
                tx,
                "peer",
                {
                    "id": "remote",
                    "withdrawn_at": "2020-01-01T00:00:00Z",
                    "federation_sequence": 12,
                },
            )
            == 1
        )
        assert await _store_memories(backend.federation, tx, "peer", [memory(11)]) == (0, 0)
        assert (
            await _Ops(tx, transaction_dialect(tx)).fetchone("SELECT id FROM memories WHERE id = ?", "fed:peer:remote")
            is None
        )
        assert await _store_memories(backend.federation, tx, "peer", [memory(13)]) == (1, 0)


@pytest.mark.asyncio
async def test_unsequenced_withdrawal_orders_equal_legacy_timestamps(backend):
    publication = memory(None)
    async with backend.transactional() as tx:
        repo = backend.federation
        assert await _store_memories(repo, tx, "peer", [publication]) == (1, 0)
        assert await _apply_withdrawal(repo, tx, "peer", {
            "id": "remote", "withdrawn_at": "2019-12-31T23:59:59Z",
        }) == 0
        withdrawal = {"id": "remote", "withdrawn_at": publication["updated"]}
        assert await _apply_withdrawal(repo, tx, "peer", withdrawal) == 1
        assert await _apply_withdrawal(repo, tx, "peer", withdrawal) == 0
        assert await _store_memories(repo, tx, "peer", [publication]) == (0, 0)
        newer = {**publication, "updated": "2020-01-01T00:00:01Z"}
        assert await _store_memories(repo, tx, "peer", [newer]) == (1, 0)


@pytest.mark.asyncio
async def test_direct_federation_orders_revisions_within_one_second(backend):
    from mnemos.domain.federation import _coerce_datetime
    from mnemos.persistence import federation_journal as journal
    from mnemos.workers.federation_memory_nats_consumer import _memory_from_event, _withdrawal_from_event

    peer = SimpleNamespace(name="peer")
    mid = "remote"
    local_id = f"fed:{peer.name}:{mid}"

    def publication(updated, content):
        return _memory_from_event({"memory_id": mid, "updated": updated, "content": content}, peer)

    initial = publication("2020-01-01T01:00:00.499999+01:00", "First revision")
    latest = publication("2020-01-01T00:00:00.500000Z", "Second revision")
    withdrawal = _withdrawal_from_event({"memory_id": mid, "updated": "2020-01-01T00:00:00.500001Z"}, peer)
    repo = backend.federation
    for item, counts in ((initial, (1, 0)), (latest, (0, 1))):
        async with backend.transactional() as tx:
            assert await _store_memories(repo, tx, peer.name, [item]) == counts
            assert await journal.is_applied_revision(tx, peer.name, mid, sequence=None, remote_updated=item["updated"])
            marker = await repo.fetch_federated_memory_marker(tx, local_id)
            assert _coerce_datetime(marker["federation_remote_updated"]) == _coerce_datetime(item["updated"])

    async with backend.transactional() as tx:
        assert await _apply_withdrawal(repo, tx, peer.name, withdrawal) == 1
    async with backend.transactional() as tx:
        assert await _store_memories(repo, tx, peer.name, [latest]) == (0, 0)
        assert await journal.is_withdrawn(tx, peer.name, mid)
        assert await repo.fetch_federated_memory_marker(tx, local_id) is None

    newer = publication("2020-01-01T00:00:00.500002Z", "Third revision")
    async with backend.transactional() as tx:
        assert await _store_memories(repo, tx, peer.name, [newer]) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("notice_first", [False, True])
async def test_direct_scope_notice_orders_equal_timestamps_and_redelivery(backend, monkeypatch, notice_first):
    import json

    from mnemos.core import lifecycle
    from mnemos.persistence import federation_journal as journal, nats_events
    from mnemos.workers import federation_memory_nats_consumer as consumer

    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
    monkeypatch.setattr(consumer, "get_node_name", lambda: "local")
    namespace = "org_acme_engineering_production_共有"
    peer = consumer.FederationMemoryPeer("direct-peer", "nats://test", namespace_filter=(namespace,))
    remote_id = f"scope-{uuid.uuid4().hex}"
    local_id = f"fed:{peer.name}:{remote_id}"

    def publication(stamp):
        return {"event_type": "memory.upsert", "event_id": f"{remote_id}.publication.{stamp}", "memory_id": remote_id,
                "source_node": "remote", "namespace": namespace, "category": "facts", "content": "body",
                "updated": f"2020-01-01T00:00:00.{stamp:06d}Z"}

    def notice(stamp):
        return nats_events.federation_memory_scope_change_event(
            {**publication(stamp), "namespace": "B"}, old_namespace=namespace,
        )

    async def deliver(event):
        prefix = (nats_events.FEDERATION_MEMORY_SUBJECT_PREFIX if event["event_type"] == "memory.upsert"
                  else nats_events.FEDERATION_STATE_SUBJECT_PREFIX)
        subject = f"{prefix}.{nats_events.safe_subject_segment(event['namespace'])}"
        await consumer.handle_message(None, peer, SimpleNamespace(subject=subject, data=json.dumps(event)))

    async def state():
        async with backend.transactional() as tx:
            marker = await backend.federation.fetch_federated_memory_marker(tx, local_id)
            return marker is not None, await journal.is_withdrawn(tx, peer.name, remote_id)

    await deliver(publication(2))
    await deliver(notice(1))
    assert await state() == (True, False)
    equal = (notice(3), publication(3)) if notice_first else (publication(3), notice(3))
    for event in equal:
        await deliver(event)
    await deliver(notice(3))
    assert await state() == (False, True)
    await deliver(publication(4))
    await deliver(notice(3))
    # A late notice with a fresh dispatch ID is still ordered by its revision.
    await deliver({**notice(3), "event_id": f"{remote_id}.late-notice"})
    assert await state() == (True, False)


@pytest.mark.asyncio
async def test_source_wire_has_sequence_and_no_revoked_content(backend):
    await insert(backend)
    first = (await feed(backend))[0]
    assert _feed_item_from_row(first).federation_sequence == first["federation_sequence"]
    await mutate(backend, "UPDATE memories SET permission_mode = 600 WHERE id = ?", "journal_one")
    event = _feed_item_from_row((await feed(backend, first))[0]).model_dump()
    assert event["type"] == "withdrawal" and "content" not in event
    replayed = _feed_item_from_row((await feed(backend))[0]).model_dump()
    assert replayed["federation_sequence"] == event["federation_sequence"]
    assert replayed["federation_event_sequence"] == first["federation_sequence"]


@pytest.mark.asyncio
async def test_single_memory_authorized_fetch_returns_durable_delete(backend):
    await insert(backend)
    await mutate(backend, "DELETE FROM memories WHERE id = ?", "journal_one")
    async with backend.transactional() as tx:
        event = await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=[])
        assert event["type"] == "withdrawal" and event["federation_sequence"] > 1
        assert (
            await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["unrelated"], categories=[]) is None
        )


@pytest.mark.asyncio
async def test_full_peer_cursor_is_persistent_and_transactional(backend):
    from mnemos.persistence.federation_journal import load_peer_cursor, save_peer_cursor

    async with backend.transactional() as tx:
        await save_peer_cursor(tx, "peer", "opaque-journal-cursor", "scope-a")
    with pytest.raises(RuntimeError):
        async with backend.transactional() as tx:
            await save_peer_cursor(tx, "peer", "uncommitted-cursor", "scope-a")
            raise RuntimeError("rollback page")
    async with backend.transactional() as tx:
        assert await load_peer_cursor(tx, "peer", "scope-a") == "opaque-journal-cursor"
        assert await load_peer_cursor(tx, "peer", "scope-b") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("canonical_deleted", [False, True])
async def test_unavailable_consolidation_target_keeps_the_loser_withdrawn(backend, canonical_deleted):
    from mnemos.persistence import federation_journal as journal

    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [memory(1)])
        if canonical_deleted:
            await _store_memories(backend.federation, tx, "peer", [{**memory(1), "id": "later"}])
            await _Ops(tx, transaction_dialect(tx)).execute(
                "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", "fed:peer:later"
            )
        await _store_memories(
            backend.federation,
            tx,
            "peer",
            [
                {
                    "id": "remote",
                    "type": "consolidation",
                    "consolidated_into": "later",
                    "consolidated_at": "2020-01-01T00:00:00Z",
                    "federation_sequence": 2,
                }
            ],
        )
        assert (
            await _Ops(tx, transaction_dialect(tx)).fetchone("SELECT id FROM memories WHERE id = ?", "fed:peer:remote")
            is None
        )
        assert await journal.is_withdrawn(tx, "peer", "remote")
        assert await backend.memories.fetch_deleted_memory_ids(tx, ["fed:peer:remote"]) == ["fed:peer:remote"]
        assert await _store_memories(backend.federation, tx, "peer", [memory(1)]) == (0, 0)
        assert await _store_memories(backend.federation, tx, "peer", [memory(3)]) == (1, 0)


@pytest.mark.asyncio
async def test_late_commit_is_published_after_cursor_without_blocking_other_writer(backend):
    if not hasattr(backend, "_pool"):
        pytest.skip("SQLite is intrinsically a single-writer database")
    import asyncio

    inserted, release = asyncio.Event(), asyncio.Event()

    async def delayed_transaction():
        async with backend.transactional() as tx:
            await _insert_tx(tx, "late")
            inserted.set()
            await release.wait()

    task = asyncio.create_task(delayed_transaction())
    try:
        await asyncio.wait_for(inserted.wait(), 3)
        await asyncio.wait_for(insert(backend, "early"), 3)
        initial = await asyncio.wait_for(feed(backend), 3)
        assert [row["id"] for row in initial] == ["early"]
    finally:
        release.set()
        await task
    late = await feed(backend, initial[-1])
    assert [row["id"] for row in late] == ["late"]
    assert late[0]["federation_sequence"] > initial[0]["federation_sequence"]


@pytest.mark.parametrize(
    "dialect,placeholder,limit",
    [
        ("postgres", "$1", "LIMIT 7"),
        ("sqlite", "?", "LIMIT 7"),
        ("mysql", "%s", "LIMIT 7"),
        ("oracle", ":1", "FETCH FIRST 7 ROWS ONLY"),
        ("db2", "?", "FETCH FIRST 7 ROWS ONLY"),
    ],
)
@pytest.mark.asyncio
async def test_current_journal_dialect_sql_and_scope_binds(monkeypatch, dialect, placeholder, limit):
    from mnemos.persistence import federation_journal as journal

    calls = []

    class Capture(_Ops):
        def __init__(self):
            super().__init__(SimpleNamespace(conn=None), dialect)

        async def execute(self, query, *params):
            calls.append((self.sql(query), params))

        async def scalar(self, query, *params):
            return 5

        async def fetchone(self, query, *params):
            return None

        async def fetchall(self, query, *params):
            calls.append((self.sql(query), params))
            return []

    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setattr(journal, "_ops", lambda tx: Capture())
    assert (
        await journal.feed_query(
            None,
            None,
            since_updated=None,
            since_id="journal:5",
            namespaces=["tenant"],
            categories=["facts"],
            limit=7,
            prefer_compressed=False,
        )
        == []
    )
    query, params = next(call for call in calls if "SELECT e.*" in call[0])
    assert placeholder in query and limit in query
    assert "e.old_exportable = 1" in query and "e.new_exportable = 1" in query
    assert "e.old_public = 1" in query and "e.new_public = 1" in query
    assert params == (5, "tenant", "facts", "tenant", "facts")
    assert "tenant" not in query and "facts" not in query


@pytest.mark.parametrize(
    "field,value",
    [
        ("namespace", "vault"),
        ("federation_source", "peer"),
        ("permission_mode", 600),
        ("deleted_at", "now"),
        ("archived_at", "now"),
        ("consolidated_into", "other"),
    ],
)
def test_current_journal_revalidates_all_live_visibility_gates(monkeypatch, field, value):
    from mnemos.persistence.federation_journal import _authorized

    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    row = {"id": "one", "namespace": "A", "category": "facts", "permission_mode": 644}
    assert _authorized(row, ["A"], ["facts"])
    assert not _authorized({**row, field: value}, ["A"], ["facts"])


@pytest.mark.asyncio
async def test_single_memory_fetch_ignores_unpublished_tail(backend):
    await insert(backend)
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for revision in range(260):
            await ops.execute("UPDATE memories SET content = ? WHERE id = ?", f"revision {revision}", "journal_one")
    async with backend.transactional() as tx:
        event = await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=[])
        assert event["cursor_id"] == "journal:256"
        assert event["federation_sequence"] == 256
        assert event["content"] == "revision 259"
    async with backend.transactional() as tx:
        event = await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=[])
        assert event["cursor_id"] == "journal:261"
        assert event["federation_sequence"] == 261


@pytest.mark.asyncio
async def test_sparse_filtered_feed_advances_empty_checkpoint(backend, monkeypatch):
    from mnemos.api.routes import federation as handler
    from mnemos.domain.federation import _decode_feed_cursor

    await insert(backend, namespace="B")
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for revision in range(256):
            await ops.execute("UPDATE memories SET content = ? WHERE id = ?", f"revision {revision}", "journal_one")
    await insert(backend, mid="visible_tail", namespace="A")
    monkeypatch.setattr(handler, "require_federation_backend", lambda: backend)
    first = await handler.federation_feed(
        None, None, since=None, namespace="A", category=None, limit=100, prefer_compressed=False, copy_embeddings=False
    )
    assert first.memories == [] and first.has_more is True
    assert _decode_feed_cursor(first.next_cursor).memory_id == "journal:256"
    second = await handler.federation_feed(
        None,
        None,
        since=first.next_cursor,
        namespace="A",
        category=None,
        limit=100,
        prefer_compressed=False,
        copy_embeddings=False,
    )
    assert [m.id for m in second.memories] == ["visible_tail"]
    assert second.has_more is False
    assert _decode_feed_cursor(second.next_cursor).memory_id == "journal:258"


@pytest.mark.asyncio
async def test_source_provenance_change_revokes_then_republishes(backend):
    await insert(backend)
    first = (await feed(backend))[0]
    await mutate(backend, "UPDATE memories SET federation_source = ? WHERE id = ?", "peer", "journal_one")
    withdrawal = (await feed(backend, first))[0]
    assert withdrawal["type"] == "withdrawal"
    await mutate(backend, "UPDATE memories SET federation_source = NULL WHERE id = ?", "journal_one")
    live = (await feed(backend, withdrawal))[0]
    assert live["type"] is None
    assert live["federation_sequence"] > withdrawal["federation_sequence"]


@pytest.mark.asyncio
async def test_private_consolidation_hides_target_identity(backend):
    await insert(backend, mid="secret-canonical-id", mode=600)
    await insert(backend)
    first = (await feed(backend))[0]
    await mutate(
        backend,
        "UPDATE memories SET consolidated_into = ?, permission_mode = 600 WHERE id = ?",
        "secret-canonical-id",
        "journal_one",
    )
    revoked = (await feed(backend, first))[0]
    assert revoked["type"] == "withdrawal"
    assert "consolidated_into" not in revoked


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("metadata", '{"secret_vaulted":true}'),
    ("permission_mode", 600),
    ("namespace", "B"),
    ("category", "notes"),
])
async def test_consolidation_requires_an_available_canonical(backend, field, value):
    await insert(backend, "other")
    await insert(backend)
    first = await feed(backend)
    await mutate(backend, f"UPDATE memories SET {field} = ? WHERE id = 'other'", value)
    await mutate(backend, "UPDATE memories SET consolidated_into = 'other' WHERE id = 'journal_one'")
    async with backend.transactional() as tx:
        single = await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=["facts"])
        page = await backend.federation.feed_query(
            tx, since_updated=first[-1]["cursor_updated"], since_id=first[-1]["cursor_id"],
            namespaces=["A"], categories=["facts"], limit=20, prefer_compressed=False,
        )
    for item in (single, next(row for row in page if row["id"] == "journal_one")):
        assert item["type"] == "withdrawal"
        assert "consolidated_into" not in item


@pytest.mark.asyncio
async def test_embedding_mutation_publishes_decodable_current_vector(backend):
    await insert(backend)
    first = (await feed(backend))[0]
    async with backend.transactional() as tx:
        vector = await padded_vector(backend, tx, [0.25, 0.5, 0.75])
        width = len(vector)
        await backend.memories.upsert_memory_embedding(tx, "journal_one", vector)
    events = await feed(backend, first, include_embedding=True)
    assert events
    item = _feed_item_from_row(events[-1], include_embedding=True)
    assert item.embedding_dim == width and item.embedding
    import base64
    import struct

    assert struct.unpack(f"<{width}f", base64.b64decode(item.embedding))[:3] == (0.25, 0.5, 0.75)
    assert "embedding" not in (await feed(backend, first))[0]


@pytest.mark.asyncio
async def test_replay_keeps_vector_attribution_for_blank_text(backend, monkeypatch):
    from mnemos.core.embedding_identity import VectorIdentity, identity_record

    monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_FENCE", "1")
    local_id = "fed:peer:remote"
    event = memory(1, "   ")
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [event])
        vector = await padded_vector(backend, tx, [0.25, 0.5, 0.75])
        await backend.memories.upsert_memory_embedding(tx, local_id, vector)
        record = identity_record(vector, VectorIdentity("local-model"))
        assert await backend.memories.record_embedding_model(tx, local_id, record)
        before = await backend.memories.fetch_embedding_models(tx, [local_id])
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", local_id
        )
    async with backend.transactional() as tx:
        assert await _store_memories(
            backend.federation, tx, "peer", [event], vector_repo=backend.memories
        ) == (0, 1)
        marker = await backend.federation.fetch_federated_memory_marker(tx, local_id)
        assert marker["deleted_at"] is None
        assert await backend.memories.fetch_embedding_models(tx, [local_id]) == before
        assert local_id in await backend.memories.list_recorded_vectors(tx)


@pytest.mark.asyncio
async def test_replaying_the_applied_revision_preserves_a_logged_local_deletion(backend, monkeypatch):
    from mnemos.persistence.deletion_log import record_direct_deletion

    monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_FENCE", "1")
    event = {**memory(1), "id": f"remote_{uuid.uuid4().hex}"}
    local_id = f"fed:peer:{event['id']}"
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (1, 0)
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        row = await ops.fetchone("SELECT id, owner_id, namespace FROM memories WHERE id = ?", local_id)
        # Use the same retained deletion state on every engine.
        await ops.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", local_id)
        await record_direct_deletion(tx, row, requested_by="operator")
        before = await backend.federation.fetch_federated_memory_marker(tx, local_id)
        assert before["deleted_at"] is not None
    async with backend.transactional() as tx:
        assert await _store_memories(backend.federation, tx, "peer", [event]) == (0, 0)
        after = await backend.federation.fetch_federated_memory_marker(tx, local_id)
        assert after["deleted_at"] == before["deleted_at"]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [None, "Peer"])
async def test_receiver_checks_source_before_sequence_and_vector_changes(backend, source, monkeypatch):
    from unittest.mock import AsyncMock

    from mnemos.domain.federation import FederationSyncError

    local_id = "fed:peer:remote"
    await insert(backend, local_id)
    if source:
        await mutate(backend, "UPDATE memories SET federation_source = ? WHERE id = ?", source, local_id)
    forget = AsyncMock()
    monkeypatch.setattr(backend.memories, "forget_foreign_vectors", forget)
    for event in (
        memory(2), {**memory(2), "federation_sequence": None},
        {**memory(2), "type": "withdrawal"},
        {**memory(2), "type": "consolidation", "consolidated_into": "another"},
        {**memory(2), "id": "another", "type": "consolidation", "consolidated_into": "remote"},
    ):
        async with backend.transactional() as tx:
            with pytest.raises(FederationSyncError, match="ownership conflict"):
                await _store_memories(backend.federation, tx, "peer", [event], vector_repo=backend.memories)
            ops = _Ops(tx, transaction_dialect(tx))
            assert await ops.scalar("SELECT COUNT(*) FROM federation_receive_state") == 0
            assert await ops.scalar("SELECT content FROM memories WHERE id = ?", local_id) == "ordinary facts"
            assert not await backend.federation.update_federated_memory_if_newer(
                tx, local_id=local_id, peer_name="peer", content="revision", category="facts",
                subcategory=None, metadata_json="{}", verbatim_content="revision", quality_rating=75,
                namespace="A", remote_updated=datetime.now(timezone.utc),
            )
    forget.assert_not_awaited()


@pytest.mark.asyncio
async def test_withdrawal_keeps_a_source_consolidation_retired_until_new_content(backend, monkeypatch):
    from mnemos.audit import route_helper

    local_id = "fed:peer:remote"
    writes = []

    async def record(tx, *, op, memory_id_str, **kwargs):
        writes.append((op, memory_id_str))

    repo = backend.federation
    async with backend.transactional() as tx:
        await _store_memories(repo, tx, "peer", [memory(1), {**memory(1), "id": "canonical"}])
        event = {**memory(2), "type": "consolidation", "consolidated_into": "canonical"}
        assert await _store_memories(repo, tx, "peer", [event]) == (0, 1)
    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    async with backend.transactional() as tx:
        await _store_memories(repo, tx, "peer", [{**memory(3), "type": "withdrawal", "id": "canonical"}])
        assert ("update", local_id) in writes
        assert await _store_memories(repo, tx, "peer", [event, memory(1)]) == (0, 0)
        ops = _Ops(tx, transaction_dialect(tx))
        assert await ops.scalar("SELECT deleted_at FROM memories WHERE id = ?", local_id) is not None
        assert await ops.scalar(
            "SELECT COUNT(*) FROM memory_versions WHERE memory_id = ? AND snapshot_by = ?",
            local_id, "system:consolidation-release",
        )
    async with backend.transactional() as tx:
        assert await _store_memories(repo, tx, "peer", [memory(4, "current")]) == (0, 1)
        row = await _Ops(tx, transaction_dialect(tx)).fetchone(
            "SELECT deleted_at, content FROM memories WHERE id = ?", local_id
        )
        assert row == {"deleted_at": None, "content": "current"}


@pytest.mark.asyncio
async def test_new_sequence_restores_previously_consolidated_replica(backend):
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [memory(1), {**memory(1), "id": "canonical"}])
        await _store_memories(
            backend.federation,
            tx,
            "peer",
            [
                {
                    "id": "remote",
                    "type": "consolidation",
                    "consolidated_into": "canonical",
                    "consolidated_at": "2020-01-01T00:00:00Z",
                    "federation_sequence": 2,
                }
            ],
        )
        await _store_memories(backend.federation, tx, "peer", [memory(3, "re-shared facts")])
        row = await _Ops(tx, transaction_dialect(tx)).fetchone(
            "SELECT id, deleted_at, consolidated_into FROM memories WHERE id = ?", "fed:peer:remote"
        )
        assert row and row["deleted_at"] is None and row["consolidated_into"] is None


@pytest.mark.asyncio
async def test_a_row_marked_after_publication_is_withdrawn_for_its_own_audience(backend, monkeypatch):
    import json

    from mnemos.core.secret_detection import VAULTED_METADATA_KEY

    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    await insert(backend, "open_one", mode=644)
    await insert(backend, "owned_one", mode=600)
    first = await feed(backend)
    assert "open_one" in {item["id"] for item in first}
    await mutate(
        backend,
        "UPDATE memories SET metadata = ? WHERE id IN ('open_one', 'owned_one')",
        json.dumps({VAULTED_METADATA_KEY: True}),
    )
    await feed(backend, cursor=first[-1])
    # As an upgraded store stands: the last event of each row says it is open.
    await mutate(
        backend, "UPDATE federation_changes SET new_exportable = 1, new_public = 1 WHERE memory_id = 'open_one'"
    )
    await mutate(
        backend, "UPDATE federation_changes SET new_exportable = 1, new_public = 0 WHERE memory_id = 'owned_one'"
    )
    backend.federation._protected_publications_withdrawn = False
    later = await feed(backend, cursor=first[-1])
    ids = {item["id"] for item in later}
    assert "open_one" in ids and "owned_one" not in ids
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT memory_id, old_public, new_exportable FROM federation_changes "
            "WHERE memory_id IN ('open_one', 'owned_one') ORDER BY seq DESC"
        )
    last = {}
    for row in rows:
        last.setdefault(row["memory_id"], (int(row["old_public"]), int(row["new_exportable"])))
    assert last == {"open_one": (1, 0), "owned_one": (0, 0)}
    # Nothing is left to withdraw: a further read adds no event.
    backend.federation._protected_publications_withdrawn = False
    await feed(backend, cursor=first[-1])
    async with backend.transactional() as tx:
        again = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT memory_id FROM federation_changes WHERE memory_id IN ('open_one', 'owned_one')"
        )
    assert len(again) == len(rows)


@pytest.mark.asyncio
async def test_journal_uses_the_top_level_marker_for_both_audiences(backend, monkeypatch):
    async with backend.transactional() as tx:
        await _insert_tx(tx, "marked", metadata='{"secret_vaulted":true}')
        await _insert_tx(tx, "mentioned", metadata='{"note":"secret_vaulted","secret_vaulted":false}')
        await _insert_tx(tx, "nested", metadata='{"nested":{"secret_vaulted":true}}')
    for private in ("0", "1"):
        monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", private)
        assert {item["id"] for item in await feed(backend)} == {"mentioned", "nested"}
        async with backend.transactional() as tx:
            assert await backend.federation.get_feed_memory(tx, "marked", namespaces=[], categories=[]) is None
    await mutate(backend, "UPDATE memories SET category = 'notes' WHERE id = 'marked'")
    await mutate(backend, "DELETE FROM memories WHERE id = 'marked'")
    assert {item["id"] for item in await feed(backend)} == {"mentioned", "nested"}


async def _replay_withdrawal_upgrade(tx):
    from pathlib import Path

    from mnemos.audit.route_helper import _is_mariadb

    dialect = transaction_dialect(tx)
    if dialect == "mysql" and _is_mariadb(tx):
        dialect = "mariadb"
    folder = "migrations" if dialect == "postgres" else "migrations_" + dialect
    path = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / folder
    upgrade = (path / "0105_federation_publication_scope.sql").read_text()
    delimiter = "@" if dialect == "db2" else ";"
    start = upgrade.index("INSERT INTO federation_changes", upgrade.index("-- 0105."))
    repair, _, remainder = upgrade[start:].partition(delimiter)
    suppress, _, _ = remainder.partition(delimiter)
    ops = _Ops(tx, transaction_dialect(tx))
    for _ in range(2):
        await ops.execute(repair)
        await ops.execute(suppress[suppress.index("UPDATE federation_changes"):])


@pytest.mark.asyncio
async def test_upgrade_suppresses_unsequenced_protected_audiences(backend):
    await insert(backend, "published")
    checkpoint = (await feed(backend))[-1]
    await insert(backend, "pending")
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("UPDATE memories SET metadata = ?", '{"secret_vaulted":true}')
        await ops.execute(
            "UPDATE federation_changes SET old_namespace = 'B', old_category = 'facts', "
            "old_exportable = 1, old_public = 1, new_exportable = 1, new_public = 1 WHERE seq IS NULL"
        )
        await _replay_withdrawal_upgrade(tx)
        assert await ops.scalar(
            "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'pending' "
            "AND (new_exportable = 1 OR old_exportable = 1)"
        ) == 0
    assert [(row["type"], row["id"]) for row in await feed(backend, checkpoint)] == [("withdrawal", "published")]
    assert await feed(backend, checkpoint, namespaces=["B"]) == []


@pytest.mark.asyncio
async def test_upgrade_resumes_each_publication_audience_independently(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend)
    await feed(backend)
    await mutate(backend, "UPDATE memories SET namespace = 'B' WHERE id = 'journal_one'")
    checkpoint = (await feed(backend))[-1]
    async with backend.transactional() as tx:
        ops = journal._ops(tx)
        await ops.execute("UPDATE memories SET metadata = ? WHERE id = 'journal_one'", '{"secret_vaulted":true}')
        await ops.execute("DELETE FROM federation_changes WHERE seq IS NULL")
        await journal._append_change(
            ops, {"id": "journal_one", "namespace": "A", "category": "facts"}, old=(1, 1), new=(0, 0)
        )
    async with backend.transactional() as tx:
        ops = journal._ops(tx)
        await _replay_withdrawal_upgrade(tx)
        await ops.execute("DELETE FROM memories WHERE id = 'journal_one'")
    for namespace in ("A", "B"):
        rows = await feed(backend, checkpoint, [namespace])
        assert [(row["type"], row["namespace"]) for row in rows] == [("withdrawal", namespace)]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    "UPDATE memories SET category = 'notes'",
    "UPDATE memories SET archived_at = CURRENT_TIMESTAMP",
    "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP",
    "DELETE FROM memories",
])
async def test_upgrade_preserves_published_audience_before_first_poll(backend, change, monkeypatch):
    from mnemos.persistence import federation_journal as journal

    monkeypatch.setenv("MNEMOS_FEDERATION_JOURNAL_COMPACTION", "1")
    await insert(backend)
    first = (await feed(backend))[0]
    async with backend.transactional() as tx:
        ops = journal._ops(tx)
        await ops.execute("UPDATE memories SET metadata = ? WHERE id = 'journal_one'", '{"secret_vaulted":true}')
        await _replay_withdrawal_upgrade(tx)
        assert await ops.scalar(
            "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'journal_one' "
            "AND seq IS NULL AND event_kind = 'withdrawal'"
        ) == 1
        await ops.execute(change + " WHERE id = 'journal_one'")
    later = await feed(backend, first, ["A"])
    assert later and {(item["type"], item["id"]) for item in later} == {("withdrawal", "journal_one")}
    assert later[0]["federation_sequence"] > first["federation_sequence"]
    assert not await feed(backend, later[-1])
    async with backend.transactional() as tx:
        ops = journal._ops(tx)
        await ops.execute("UPDATE federation_changes SET changed_at = ?", journal._cutoff(60, ops.dialect))
        # The original publication and the suppressed marker change both precede the withdrawal.
        assert await journal.compaction_backlog(tx, older_than_days=30) == 2
        assert await journal.compact(tx, older_than_days=30) == 2
        assert await journal.compaction_backlog(tx, older_than_days=30) == 0
        item = await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=["facts"])
        assert item["type"] == "withdrawal" and "content" not in item
        assert item["federation_event_sequence"] == later[0]["federation_event_sequence"]
        assert await backend.federation.get_feed_memory(tx, "journal_one", namespaces=["A"], categories=["notes"]) is None


@pytest.mark.asyncio
async def test_consolidated_publication_gets_a_new_durable_withdrawal(backend, monkeypatch):
    from mnemos.persistence import federation_journal as journal

    monkeypatch.setenv("MNEMOS_FEDERATION_JOURNAL_COMPACTION", "1")
    await insert(backend, "earlier")
    await insert(backend, "canonical")
    first = await feed(backend)
    await mutate(
        backend, "UPDATE memories SET consolidated_into = 'canonical', consolidated_at = CURRENT_TIMESTAMP "
        "WHERE id = 'earlier'",
    )
    consolidation = (await feed(backend, first[-1]))[-1]
    assert consolidation["type"] == "consolidation"
    await mutate(backend, "UPDATE memories SET category = 'later' WHERE id = 'earlier'")
    assert await feed(backend, consolidation) == []
    async with backend.transactional() as tx:
        ops = journal._ops(tx)
        await ops.execute("UPDATE federation_changes SET changed_at = ?", journal._cutoff(60, ops.dialect))
        assert await journal.compaction_backlog(tx, older_than_days=30) == 1
        assert await journal.compact(tx, older_than_days=30) == 1
        assert await ops.scalar(
            "SELECT old_category FROM federation_changes WHERE memory_id = 'earlier' AND old_exportable = 1"
        ) == "facts"
    # Model a store whose last published event predates marker-aware journaling.
    await mutate(backend, "UPDATE memories SET metadata = ? WHERE id = 'earlier'", '{"secret_vaulted":true}')
    await mutate(backend, "DELETE FROM federation_changes WHERE memory_id = 'earlier' AND seq IS NULL")
    async with backend.transactional() as tx:
        single = await backend.federation.get_feed_memory(tx, "earlier", namespaces=["A"], categories=["facts"])
    assert single["type"] == "withdrawal"
    assert single["federation_sequence"] > consolidation["federation_sequence"]
    later = await feed(backend, consolidation)
    assert [(event["type"], event["federation_sequence"]) for event in later] == [
        ("withdrawal", single["federation_sequence"])
    ]
    assert await feed(backend, later[-1]) == []
    await mutate(backend, "UPDATE memories SET category = 'notes' WHERE id = 'earlier'")
    assert await feed(backend, later[-1]) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("sequence", [None, 10])
async def test_replica_reconciliation_keeps_a_durable_withdrawal(backend, monkeypatch, sequence):
    from mnemos.audit import route_helper
    from unittest.mock import AsyncMock

    from tests.test_portability_fixes_r2_cross_backend import ROOT_USER, _export, _import

    backup_event = memory(sequence)
    await insert(backend, "fed:peer:local")
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [backup_event])
    backup = await _export(backend, include_secrets=True)
    backup = backup.model_copy(update={
        "records": [row for row in backup.records if row.id == "fed:peer:remote"],
        "memory_versions": [], "memory_branches": [],
    })
    assert len(backup.records) == 1
    record = AsyncMock()
    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        if sequence is None:
            await ops.execute("DELETE FROM federation_receive_state")
        await ops.execute("DELETE FROM federation_changes")
        assert await backend.federation.confirm_replica_withdrawal(tx, "peer", "remote") == 1
        assert await backend.federation.confirm_replica_withdrawal(tx, "peer", "remote") == 0
        with pytest.raises(ValueError, match="ownership conflict"):
            await backend.federation.confirm_replica_withdrawal(tx, "peer", "local")
        assert await ops.scalar("SELECT id FROM memories") == "fed:peer:local"
        assert await ops.scalar("SELECT COUNT(*) FROM federation_changes") == 0
        state = await ops.fetchone("SELECT * FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?",
                                   "peer", "remote")
        assert state["withdrawn"] == 1 and state["last_sequence"] == sequence and state["remote_updated"] is not None
    assert record.await_args.kwargs["op"] == "delete"
    assert record.await_args.kwargs["memory_id_str"] == "fed:peer:remote"
    restored = await _import(backend, backup, user=ROOT_USER, preserve_owner=True)
    assert restored.imported == 0 and restored.deleted_skipped == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("sequence", [1, 2])
async def test_reopened_replica_can_be_archived_again(backend, monkeypatch, sequence):
    pytest.importorskip("zstandard")
    monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_FENCE", "1")
    local_id = "fed:peer:remote"
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [memory(1)])
        await backend.admin_lifecycle.archive_memory(tx, local_id, "alice")
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        revision = memory(1) if sequence == 1 else memory(2, "second revision")
        assert await _store_memories(backend.federation, tx, "peer", [revision]) == (0, 1)
        assert await ops.scalar("SELECT content FROM memories WHERE id = ?", local_id) == revision["content"]
        assert await ops.scalar("SELECT COUNT(*) FROM memory_archive WHERE id = ?", local_id) == 0
        await backend.admin_lifecycle.archive_memory(tx, local_id, "alice")
        assert await ops.scalar("SELECT COUNT(*) FROM memory_archive WHERE id = ?", local_id) == 1


@pytest.mark.asyncio
async def test_mysql_archive_audits_use_the_stored_vector_bytes(backend, monkeypatch):
    pytest.importorskip("zstandard")
    from mnemos.audit import route_helper
    from mnemos.persistence.worker_lifecycle import sweep_for_archival

    signed = {}
    expected = {}

    async def record(tx, *, op, memory_id_str, snapshot, **kwargs):
        assert op == "archive"
        signed[memory_id_str] = route_helper.normalize_embedding(snapshot["embedding"])

    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    async with backend.transactional() as tx:
        if transaction_dialect(tx) != "mysql":
            pytest.skip("MySQL and MariaDB vector storage")
        for mid in ("manual", "scheduled"):
            await _insert_tx(tx, mid)
            await backend.memories.upsert_memory_embedding(tx, mid, [1.0000001192092896, 0.123456789, 0.5])
            snapshot = await route_helper.fetch_audit_snapshot(tx, mid)
            expected[mid] = route_helper.normalize_embedding(snapshot["embedding"])
            assert len(expected[mid]) == 12
        await backend.admin_lifecycle.archive_memory(tx, "manual", "alice")
    assert await sweep_for_archival(backend, namespace="A", archive_after_days=1, batch_size=2) == 1
    assert signed == expected


@pytest.mark.asyncio
async def test_mysql_restore_uses_current_archive_after_an_earlier_read(backend):
    pytest.importorskip("zstandard")
    lifecycle = backend.admin_lifecycle
    async with backend.transactional() as tx:
        if transaction_dialect(tx) != "mysql":
            pytest.skip("MySQL and MariaDB locking reads")
        await _insert_tx(tx)
        await lifecycle.archive_memory(tx, "journal_one", "alice")
    async with backend.transactional() as reader:
        ops = _Ops(reader, "mysql")
        assert await ops.scalar("SELECT archived_at FROM memories WHERE id = 'journal_one'")
        async with backend.transactional() as writer:
            await lifecycle.restore_memory(writer, "journal_one", "alice")
            await _Ops(writer, "mysql").execute("UPDATE memories SET content = 'second' WHERE id = 'journal_one'")
            await lifecycle.archive_memory(writer, "journal_one", "alice")
        await lifecycle.restore_memory(
            reader, "journal_one", "alice", expected_owner_id="alice", expected_namespace="A"
        )
    async with backend.transactional() as tx:
        ops = _Ops(tx, "mysql")
        assert await ops.scalar("SELECT content FROM memories WHERE id = 'journal_one'") == "second"
        assert await ops.scalar("SELECT COUNT(*) FROM memory_archive WHERE id = 'journal_one'") == 0


@pytest.mark.asyncio
async def test_withdrawal_removes_only_the_addressed_archive_and_records_survivors(backend, monkeypatch):
    pytest.importorskip("zstandard")
    from mnemos.audit import route_helper

    short = uuid.uuid4().hex[:10]
    remote = f"fed:peer:{short}"
    target = f"fed:peer:{remote}"
    holder = f"fed:peer:holder-{short}"
    async with backend.transactional() as tx:
        records = [{**memory(1), "id": key} for key in (short, remote, "holder-" + short)]
        assert await _store_memories(backend.federation, tx, "peer", records) == (3, 0)
        await backend.admin_lifecycle.archive_memory(tx, target, "alice")
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memories SET consolidated_into = ? WHERE id = ?", target, holder
        )
    event = {"id": remote, "withdrawn_at": memory(2)["updated"], "federation_sequence": 2}
    writes = []

    async def record(tx, *, op, memory_id_str, **kwargs):
        writes.append((op, memory_id_str))
        if op == "delete" and len(writes) == 2:
            raise RuntimeError("audit unavailable")

    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    with pytest.raises(RuntimeError, match="audit unavailable"):
        async with backend.transactional() as tx:
            await _apply_withdrawal(backend.federation, tx, "peer", event)
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        assert await ops.scalar("SELECT consolidated_into FROM memories WHERE id = ?", holder) == target
        assert await ops.scalar("SELECT id FROM memory_archive WHERE id = ?", target) == target
        assert await _apply_withdrawal(backend.federation, tx, "peer", event) == 1
        assert await _apply_withdrawal(backend.federation, tx, "peer", event) == 0
        assert await ops.fetchone("SELECT id FROM memories WHERE id = ?", target) is None
        assert await ops.fetchone("SELECT id FROM memory_archive WHERE id = ?", target) is None
        assert await ops.scalar("SELECT id FROM memories WHERE id = ?", remote) == remote
        row = await ops.fetchone("SELECT consolidated_into FROM memories WHERE id = ?", holder)
        assert row["consolidated_into"] is None
    assert writes == [("update", holder), ("delete", target)] * 2


@pytest.mark.asyncio
async def test_refusal_keeps_the_archive_and_applied_sequence_together(backend, monkeypatch):
    pytest.importorskip("zstandard")
    local_id = "fed:peer:remote"
    async with backend.transactional() as tx:
        await _store_memories(backend.federation, tx, "peer", [memory(1)])
        await backend.admin_lifecycle.archive_memory(tx, local_id, "alice")
    checked = []

    async def check(tx, ids):
        checked.extend(ids)

    monkeypatch.setattr(backend.memories, "forget_foreign_vectors", check)
    counters = {}
    records = [
        {**memory(2), "metadata": {"origin": "invalid"}},
        {**memory(3), "quality_rating": 101},
        {**memory(4), "id": "next"},
    ]
    async with backend.transactional() as tx:
        assert await _store_memories(
            backend.federation, tx, "peer", records, counters=counters, vector_repo=backend.memories
        ) == (1, 0)
    assert counters["refused_origin_ids"] == counters["refused_quality_ids"] == [local_id]
    assert local_id not in checked
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        assert await ops.scalar("SELECT archived_at FROM memories WHERE id = ?", local_id) is not None
        assert await ops.scalar("SELECT id FROM memory_archive WHERE id = ?", local_id) == local_id
        assert await ops.scalar(
            "SELECT last_sequence FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?", "peer", "remote"
        ) == 1
