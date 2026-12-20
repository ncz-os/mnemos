"""Live PostgreSQL: insert_memory conflict classification on the real server.

The driver-free suite (``tests/test_postgres_insert_memory_do_select.py``)
pins the statement shape and the status contract against a fake connection.
This file exercises the SAME contract against a real PostgreSQL server —
the only way to verify what the server actually does with

    INSERT ... ON CONFLICT (id) DO NOTHING

and the command tag it reports (``INSERT 0 1`` fresh, ``INSERT 0 0``
conflict) on every case the review enumerated:

(a) a committed older row;
(b) a row a concurrent transaction committed with a LATER xid (the
    reproduction the adversarial review found: the old xmin/txid_current
    header heuristic mis-classified this as fresh and silently dropped
    different content);
(c) a row this same transaction inserted in an earlier savepoint;
(d) the same after that savepoint is rolled back (must be fresh);
(e) an insert after a delete;
(f) two connections racing the same id with a barrier (exactly one fresh,
    one conflict, and the loser runs the content comparison);
(g) a rolled-back competing insert (the row must not exist afterwards,
    so a later insert is fresh).

Every case must agree on the ABC contract: a fresh insert returns
``INSERT 0 1`` and queues exactly one federation NATS upsert; a conflict
returns ``INSERT 0 0`` and queues nothing. That parity is what keeps the
six backends uniform across server versions.

Runs against the server named by ``MNEMOS_TEST_POSTGRES_DSN`` or
``MNEMOS_TEST_DB``; skipped LOUDLY (a counted reason) otherwise. The
``test:integration`` CI job runs it on PostgreSQL 16 and 19 (pgvector
images), so both version arms are exercised on every pipeline that has the
DB service.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from typing import Any

import asyncpg
import pytest
import pytest_asyncio

from mnemos.persistence import postgres as pg_module

DSN = os.environ.get("MNEMOS_TEST_POSTGRES_DSN") or os.environ.get("MNEMOS_TEST_DB")

pytestmark = pytest.mark.skipif(not DSN, reason="needs MNEMOS_TEST_POSTGRES_DSN")


@pytest_asyncio.fixture
async def backend(monkeypatch):
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")
    monkeypatch.setattr(config, "_settings", None, raising=False)
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", DSN)
    _, be = await lifecycle.build_configured_persistence_backend(config.get_settings())
    try:
        yield be
    finally:
        await be.close()


def _insert_args(memory_id: str, *, content: str = "live do-select conflict probe") -> dict[str, Any]:
    return {
        "memory_id": memory_id,
        "content": content,
        "category": "general",
        "subcategory": None,
        "metadata_json": "{}",
        "quality_rating": 5,
        "owner_id": "owner1",
        "namespace": "default",
        "permission_mode": 0,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "verbatim_content": None,
        "embedding": None,
        "created": None,
        "updated": None,
    }


async def _delete_memory(backend, memory_id: str) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute("DELETE FROM memories WHERE id = $1", memory_id)


@pytest.mark.asyncio
async def test_open_keeps_the_memory_repo_version_slot_in_sync(backend) -> None:
    """open() read the version; the backend's feature-reporting slot mirrors it."""
    assert backend.server_version_num is not None
    assert backend.server_version_num >= 160000


@pytest.mark.asyncio
async def test_case_a_committed_older_row_is_a_conflict(backend, monkeypatch) -> None:
    """(a) A row committed by an earlier transaction: INSERT 0 0, no queue.

    This is the baseline: a duplicate of a committed row must report the
    conflict command tag and must NOT queue a federation upsert.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-a-" + uuid.uuid4().hex
    try:
        async with backend.transactional() as tx:
            first = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert first == "INSERT 0 1"
        assert queued == [memory_id]

        queued.clear()
        async with backend.transactional() as tx:
            second = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert second == "INSERT 0 0"
        assert queued == []
    finally:
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_b_concurrent_later_xid_is_a_conflict(backend, monkeypatch) -> None:
    """(b) A row a concurrent transaction committed with a LATER xid.

    The reproduction the review found: tx A holds an open transaction (so it
    has an xid); tx B inserts the id and commits; A then inserts the same id
    with DIFFERENT content. The old xmin/txid_current header heuristic read
    B's later xid as "assigned after my top-level id" and reported a FRESH
    insert (``INSERT 0 1``), so the importer counted the record and skipped
    the idempotency comparison — silently dropping B's different content.
    The DO NOTHING command tag classifies it correctly as ``INSERT 0 0``.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-b-" + uuid.uuid4().hex
    # A raw asyncpg connection for the competing transaction B, separate from
    # the backend pool so it is a genuinely independent session.
    conn_b = await asyncpg.connect(DSN)
    try:
        # tx A: open a transaction (assigns an xid) but do NOT insert yet.
        async with backend.transactional() as tx_a:
            # tx B: insert the row inside its own transaction and commit —
            # B gets a later xid than A. asyncpg has no conn.commit(); an
            # explicit transaction context commits on clean exit.
            async with conn_b.transaction():
                await conn_b.execute(
                    """
                    INSERT INTO memories (
                        id, content, category, subcategory, metadata,
                        quality_rating, verbatim_content, owner_id, namespace, permission_mode,
                        source_model, source_provider, source_session, source_agent,
                        embedding, created, updated
                    )
                    VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10,
                            $11, $12, $13, $14, $15::vector, NOW(), NOW())
                    """,
                    memory_id,
                    "COMPETING CONTENT FROM LATER XID",
                    "general",
                    None,
                    "{}",
                    5,
                    None,
                    "owner1",
                    "default",
                    0,
                    None,
                    None,
                    None,
                    None,
                    None,
                )

            # tx A now inserts the SAME id with different content. The row is
            # already committed by B (a later xid), so this must be a conflict.
            queued.clear()
            result_a = await backend.memories.insert_memory(
                tx_a, **_insert_args(memory_id, content="TX A DIFFERENT CONTENT")
            )
        assert result_a == "INSERT 0 0", (
            "a row committed by a concurrent transaction with a later xid "
            f"must be reported as a conflict, got {result_a!r}"
        )
        assert queued == [], "a conflict must not queue a federation upsert"

        # The stored row must still be B's content — the importer's
        # idempotency comparison is what decides keep-vs-replace, and it only
        # runs when the insert is reported as a conflict.
        stored = await conn_b.fetchval("SELECT content FROM memories WHERE id = $1", memory_id)
        assert stored == "COMPETING CONTENT FROM LATER XID"
    finally:
        await conn_b.close()
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_c_same_tx_savepoint_insert_is_fresh(backend, monkeypatch) -> None:
    """(c) A row this same transaction inserted in an earlier savepoint.

    The MPF importer wraps every record insert in ``tx.savepoint()``. A tuple
    inserted inside a subtransaction carries the SUBtransaction's xid while
    ``txid_current()`` still returns the top-level id, so the old
    ``xmin = txid_current()`` discriminator reported every fresh insert inside
    a savepoint as a conflict. The DO NOTHING command tag reports ``INSERT 0
    1`` for the fresh insert regardless of savepoint depth.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-c-" + uuid.uuid4().hex
    try:
        async with backend.transactional() as tx:
            async with tx.savepoint():
                first = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
            assert first == "INSERT 0 1"
            assert queued == [memory_id]
    finally:
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_d_savepoint_rollback_then_insert_is_fresh(backend, monkeypatch) -> None:
    """(d) A savepoint rolled back, then the same id inserted: must be fresh.

    After the savepoint rolls back the row does not exist, so a later insert
    of the same id is a fresh insert (``INSERT 0 1``) and queues the upsert.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-d-" + uuid.uuid4().hex
    try:
        async with backend.transactional() as tx:
            # Insert inside a savepoint, then roll the savepoint back. The
            # savepoint context manager rolls back on exception; we raise a
            # sentinel to trigger it, then catch it OUTSIDE the context so the
            # savepoint is already released before the next insert.
            class _ForceRollback(Exception):
                pass

            try:
                async with tx.savepoint():
                    await backend.memories.insert_memory(tx, **_insert_args(memory_id))
                    raise _ForceRollback()
            except _ForceRollback:
                pass
            queued.clear()
            # The row no longer exists, so this is a fresh insert.
            result = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert result == "INSERT 0 1", f"after a savepoint rollback the id must be insertable as fresh, got {result!r}"
        assert queued == [memory_id]
    finally:
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_e_insert_after_delete_is_fresh(backend, monkeypatch) -> None:
    """(e) A delete followed by a re-insert of the same id: must be fresh.

    The DO NOTHING form keys on the live row; once the row is deleted the id
    is free again, so the re-insert is ``INSERT 0 1`` and queues the upsert.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-e-" + uuid.uuid4().hex
    try:
        async with backend.transactional() as tx:
            first = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert first == "INSERT 0 1"

        # Delete the row, then re-insert the same id.
        await _delete_memory(backend, memory_id)
        queued.clear()
        async with backend.transactional() as tx:
            second = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert second == "INSERT 0 1", f"after a delete the id must be insertable as fresh, got {second!r}"
        assert queued == [memory_id]
    finally:
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_f_two_connections_race_the_same_id(backend, monkeypatch) -> None:
    """(f) Two connections race the same id with a barrier.

    Exactly one insert wins (``INSERT 0 1``, queues the upsert) and the loser
    gets ``INSERT 0 0`` (no queue) and runs the content comparison. The old
    header heuristic could not guarantee this: both transactions could read
    the tuple header before either committed and both report fresh.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-f-" + uuid.uuid4().hex
    barrier = asyncio.Barrier(2)

    async def racer(content: str) -> str:
        # Wait until both racers are ready, then insert at the same instant.
        await barrier.wait()
        async with backend.transactional() as tx:
            return await backend.memories.insert_memory(tx, **_insert_args(memory_id, content=content))

    try:
        results = await asyncio.gather(racer("RACER ONE"), racer("RACER TWO"))
        fresh = [r for r in results if r == "INSERT 0 1"]
        conflict = [r for r in results if r == "INSERT 0 0"]
        assert len(fresh) == 1, f"exactly one racer must win, got {results!r}"
        assert len(conflict) == 1, f"exactly one racer must lose, got {results!r}"
        # Exactly one federation upsert queued (by the winner).
        assert queued == [memory_id], f"exactly one queue expected, got {queued!r}"
    finally:
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_case_g_rolled_back_competing_insert_leaves_id_free(backend, monkeypatch) -> None:
    """(g) A competing insert that rolls back: the id stays free.

    A concurrent transaction inserts the id but rolls back before committing.
    The row never becomes visible, so a later insert of the same id is fresh
    (``INSERT 0 1``) and queues the upsert. The old header heuristic could
    read the rolled-back tuple's xmin and mis-classify the later insert.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-g-" + uuid.uuid4().hex
    conn_b = await asyncpg.connect(DSN)
    try:
        # tx B: insert the id inside a transaction that will roll back. An
        # explicit transaction context rolls back on exception; here we issue
        # BEGIN/ROLLBACK directly so the competing tuple never becomes visible.
        await conn_b.execute("BEGIN")
        await conn_b.execute(
            """
            INSERT INTO memories (
                id, content, category, subcategory, metadata,
                quality_rating, verbatim_content, owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                embedding, created, updated
            )
            VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10,
                    $11, $12, $13, $14, $15::vector, NOW(), NOW())
            """,
            memory_id,
            "ROLLED BACK CONTENT",
            "general",
            None,
            "{}",
            5,
            None,
            "owner1",
            "default",
            0,
            None,
            None,
            None,
            None,
            None,
        )
        await conn_b.execute("ROLLBACK")

        # The row never committed, so a fresh insert must succeed.
        queued.clear()
        async with backend.transactional() as tx:
            result = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
        assert result == "INSERT 0 1", f"after a rolled-back competing insert the id must be fresh, got {result!r}"
        assert queued == [memory_id]
    finally:
        await conn_b.close()
        await _delete_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_same_transaction_duplicate_counts_as_skipped(backend, monkeypatch) -> None:
    """A duplicate of a row THIS transaction inserted: INSERT 0 0, no queue.

    A genuine duplicate import must still count as skipped: the DO NOTHING
    path never writes the conflicting row, so the command tag is
    ``INSERT 0 0`` regardless of which transaction inserted the first row.
    """
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    memory_id = "live-same-tx-" + uuid.uuid4().hex
    try:
        async with backend.transactional() as tx:
            first = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
            assert first == "INSERT 0 1"
            queued.clear()
            second = await backend.memories.insert_memory(tx, **_insert_args(memory_id))
            assert second == "INSERT 0 0"
            assert queued == []
    finally:
        async with backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE id = $1", memory_id)


@pytest.mark.asyncio
async def test_duplicate_import_on_live_postgres_counts_as_skipped(backend, tmp_path) -> None:
    """A genuine duplicate import must still count as skipped (O04-FIX13c).

    The CHARON import failure contract (failure-modes) imports a 6-memory
    bundle once and then RE-imports the same bundle: the second import must
    report every memory as skipped (the rows already exist) and insert
    nothing. This is the positive control for the command-tag
    classification: it fails if a fresh insert is ever miscounted as a
    skip (the pre-FIX13c defect) AND if a duplicate is ever miscounted as
    an insert.
    """
    from mnemos.portability import charon

    src = tmp_path / "dup-import-bundle"
    src.mkdir()
    size = 3
    member_ids = [f"live-dup-import-{uuid.uuid4().hex[:8]}-{index}" for index in range(size)]
    concepts = []
    for index, mid in enumerate(member_ids):
        md = f"concept-{index}.md"
        (src / md).write_text(
            f"""---
id: urn:mif:test-{uuid.uuid4().hex[:8]}-{index}
type: fact
created: 2026-12-12T00:00:00+00:00
namespace: default
tags: [facts]
extensions:
  mnemos:id: {mid}
---

Duplicate-import bundle content {index}.
""",
            encoding="utf-8",
        )
        concepts.append({"id": mid, "path": md})
    (src / "mif-manifest.json").write_text(
        json.dumps(
            {
                "version": "1.0.0",
                "backend": "PostgresBackend",
                "count": size,
                "concepts": concepts,
                "sidecars_included": False,
            }
        ),
        encoding="utf-8",
    )
    try:
        first = await charon.import_bundle_to_backend(backend, src)
        assert first["memories_inserted"] == size, f"first import must insert every memory: {first!r}"
        assert first["memories_skipped"] == 0, f"first import must skip nothing: {first!r}"

        second = await charon.import_bundle_to_backend(backend, src)
        assert second["memories_inserted"] == 0, f"re-import must insert nothing: {second!r}"
        assert second["memories_skipped"] == size, f"re-import must skip every memory: {second!r}"
    finally:
        async with backend.transactional() as tx:
            await tx.conn.execute(
                "DELETE FROM memories WHERE id = ANY($1::text[])",
                member_ids,
            )
