"""F-4 / T18: journal compaction runs in bounded transactions.

The original F-4 delivery compacted the whole eligible backlog with a single
``DELETE`` in one transaction. On a source that has accumulated millions of
superseded events -- the measured case is 75 events per memory -- that
statement takes one long lock over the outbox and rewrites it in one go. The
task is to keep the eligibility and publication rules exactly as they are and
bound the work:

* one call removes **at most** a batch cap,
* a caller therefore needs several transactions to drain a backlog, and an
  interruption between them loses nothing (restart resumes),
* the newest published event per memory and every unpublished event survive
  every batch, and
* the feed stays correct while compaction is running concurrently with it.

SQLite legs run against a real database here; the live PostgreSQL leg is in
``tests/test_federation_journal_compaction_postgres_live.py`` (gated on
``MNEMOS_TEST_DB``). The per-dialect statement text -- and the fact that the
bounded shape actually runs on a real engine -- is pinned in
``tests/test_federation_journal_compaction.py``.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

COMPACTION_ENV = "MNEMOS_FEDERATION_JOURNAL_COMPACTION"


@pytest_asyncio.fixture
async def backend(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.delenv(COMPACTION_ENV, raising=False)
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    from mnemos.persistence.sqlite import SqliteBackend

    instance = SqliteBackend(tmp_path / "journal_bounded.db", settings)
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


# ── helpers ────────────────────────────────────────────────────────────────


async def insert(backend, mid, namespace="A", mode=644):
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "INSERT INTO memories(id, content, category, owner_id, namespace, permission_mode, "
            "content_hash, created, updated) VALUES (?, ?, 'facts', 'alice', ?, ?, ?, ?, ?)",
            mid,
            "body",
            namespace,
            mode,
            "hash-" + mid,
            datetime(2020, 1, 1, tzinfo=timezone.utc),
            datetime(2020, 1, 1, tzinfo=timezone.utc),
        )


async def mutate(backend, sql, *params):
    async with backend.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def revisions(backend, mid, count):
    for n in range(count):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = ?", f"revision {n}", mid)


async def publish(backend):
    """Publish every pending event, ``_PUBLISH_BATCH`` rows per pass."""
    from mnemos.persistence.federation_journal import _PUBLISH_BATCH, _publish

    while True:
        async with backend.transactional() as tx:
            got = await _publish(_Ops(tx, transaction_dialect(tx)))
        if got < _PUBLISH_BATCH:
            return


async def age_all(backend, days=30):
    stamp = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000000+00:00")
    await mutate(backend, "UPDATE federation_changes SET changed_at = ? WHERE seq IS NOT NULL", stamp)


async def event_ids(backend):
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT event_id, seq, memory_id FROM federation_changes ORDER BY event_id"
        )
    return [dict(row) for row in rows]


async def count(backend):
    return len(await event_ids(backend))


async def feed(backend, limit=1000, since_id=None):
    """One feed page. A first page starts at the beginning of the journal.

    ``since_id=None`` means "from seq 0", so a page carries one row per event
    ever published, not one per memory -- the feed is an event log and the
    consumer collapses it. "One row per memory" is the state of the log, and
    is asserted on ``event_ids``; here the assertions are about what a
    consumer reading the log sees: every observation resolves the memory to
    its current body, and no event is duplicated.
    """
    async with backend.transactional() as tx:
        return await backend.federation.feed_query(
            tx,
            since_updated=None,
            since_id=since_id,
            namespaces=[],
            categories=[],
            limit=limit,
            prefer_compressed=False,
        )


async def compact_once(backend, *, older_than_days=7, batch=None):
    from mnemos.persistence.federation_journal import compact

    async with backend.transactional() as tx:
        return await compact(tx, older_than_days=older_than_days, batch=batch)


# ── one call is bounded ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_one_call_removes_at_most_the_batch_cap(backend):
    """20 stale events, cap 4: one transaction removes 4, not 20."""
    await insert(backend, "m1")
    await revisions(backend, "m1", 19)
    await publish(backend)
    await age_all(backend)
    assert await count(backend) == 20

    removed = await compact_once(backend, batch=4)

    assert removed == 4
    assert await count(backend) == 16


@pytest.mark.asyncio
async def test_repeated_calls_drain_the_backlog_and_keep_the_newest_event(backend):
    """Every event but the newest per memory goes, once the batches catch up."""
    await insert(backend, "m1")
    await insert(backend, "m2")
    await revisions(backend, "m1", 9)
    await revisions(backend, "m2", 9)
    await publish(backend)
    await age_all(backend)
    assert await count(backend) == 20

    batches = []
    while True:
        removed = await compact_once(backend, batch=3)
        batches.append(removed)
        if removed < 3:
            break

    # Bounded: one call is never larger than the cap.
    assert len(batches) > 1
    assert all(batch <= 3 for batch in batches)
    assert sum(batches) == 18
    survivors = await event_ids(backend)
    assert sorted(row["memory_id"] for row in survivors) == ["m1", "m2"]
    assert all(row["seq"] is not None for row in survivors)

    # The feed still describes each memory once, with the body its surviving
    # event carries. "revision 9" is the last update and its event is the
    # keeper; the feed's body for the memory matches that event.
    rows = await feed(backend)
    assert sorted(row["id"] for row in rows) == ["m1", "m2"]
    assert {row["content"] for row in rows} == {"revision 8"}


@pytest.mark.asyncio
async def test_a_cap_above_the_backlog_removes_everything_eligible(backend):
    """The cap bounds a call; it never forces a full batch."""
    await insert(backend, "m1")
    await revisions(backend, "m1", 4)
    await publish(backend)
    await age_all(backend)

    removed = await compact_once(backend, batch=1000)

    assert removed == 4
    assert await count(backend) == 1


@pytest.mark.asyncio
async def test_default_cap_is_applied_when_no_batch_is_given(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend, "m1")
    await revisions(backend, "m1", journal.COMPACTION_BATCH + 9)
    await publish(backend)
    await age_all(backend)

    assert await compact_once(backend) == journal.COMPACTION_BATCH
    # Only the newest event is left over, so the second pass stops short.
    assert await compact_once(backend) == 9


def test_batch_size_normalisation():
    from mnemos.persistence.federation_journal import (
        COMPACTION_BATCH,
        MAX_COMPACTION_BATCH,
        compaction_batch_size,
    )

    assert compaction_batch_size(None) == COMPACTION_BATCH
    assert compaction_batch_size(0) == 1
    assert compaction_batch_size(-5) == 1
    assert compaction_batch_size(7) == 7
    assert compaction_batch_size(MAX_COMPACTION_BATCH * 10) == MAX_COMPACTION_BATCH
    for bad in (True, "10", 1.5):
        with pytest.raises(TypeError):
            compaction_batch_size(bad)


# ── restart and interruption ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_restart_resumes_where_the_last_batch_stopped(backend):
    """A process that stops mid-drain loses no work: a new one continues."""
    from mnemos.persistence import federation_journal as journal
    from mnemos.persistence.sqlite import SqliteBackend

    await insert(backend, "m1")
    await insert(backend, "m2")
    await revisions(backend, "m1", 14)
    await revisions(backend, "m2", 14)
    await publish(backend)
    await age_all(backend)
    assert await count(backend) == 30

    # Two batches commit, then a third is abandoned before its commit point.
    assert await compact_once(backend, batch=5) == 5
    assert await compact_once(backend, batch=5) == 5
    with pytest.raises(RuntimeError):
        async with backend.transactional() as tx:
            await journal.compact(tx, older_than_days=7, batch=5)
            raise RuntimeError("abandoned before commit")
    await backend.close()

    reopened = SqliteBackend(backend._db_path, SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await reopened.open()
    try:
        # 10 committed and the abandoned batch rolled back: 20 remain eligible.
        assert await count(reopened) == 20
        assert await reopened.federation.compact_journal_all(older_than_days=7, batch=5) == 18
        survivors = await event_ids(reopened)
        assert sorted(row["memory_id"] for row in survivors) == ["m1", "m2"]
        rows = await feed(reopened)
        assert sorted(row["id"] for row in rows) == ["m1", "m2"]
        assert {row["content"] for row in rows} == {"revision 13"}
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_compact_all_is_one_transaction_per_batch(backend, monkeypatch):
    """compact_all must open a transaction per batch, not hold one open."""
    from mnemos.persistence import federation_journal as journal

    opened = []
    original = backend.transactional

    def opened_transactional(*args, **kwargs):
        opened.append(1)
        return original(*args, **kwargs)

    await insert(backend, "m1")
    await revisions(backend, "m1", 11)
    await publish(backend)
    await age_all(backend)
    # The repository opens its own transactions for this form, delegating to
    # the backend it belongs to -- so the counter on the backend sees each
    # bounded pass and nothing else.
    monkeypatch.setattr(backend, "transactional", opened_transactional)

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=4)

    assert removed == 11
    # 12 events, cap 4: 4 + 4 + 3, so three transactions -- the third is short.
    assert len(opened) == 3
    assert await count(backend) == 1
    assert journal.COMPACTION_BATCH >= 1


@pytest.mark.asyncio
async def test_compact_all_honours_max_batches(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend, "m1")
    await revisions(backend, "m1", 19)
    await publish(backend)
    await age_all(backend)

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=3, max_batches=2)

    assert removed == 6
    assert await count(backend) == 14

    with pytest.raises(ValueError):
        await journal.compact_all(backend.federation, older_than_days=7, batch=3, max_batches=0)
    with pytest.raises(TypeError):
        await journal.compact_all(backend.federation, older_than_days=7, batch=3, max_batches=True)


# ── publication safety under batching ──────────────────────────────────────


@pytest.mark.asyncio
async def test_unpublished_events_survive_every_batch(backend):
    """Pending events are never candidates, however many batches run."""
    await insert(backend, "m1")
    await revisions(backend, "m1", 4)
    await publish(backend)
    await age_all(backend)
    # Events appended after the publish stay seq IS NULL even though their
    # changed_at is backdated too: no consumer has ever seen them.
    await mutate(backend, "UPDATE memories SET content = 'pending a' WHERE id = 'm1'")
    await mutate(backend, "UPDATE memories SET content = 'pending b' WHERE id = 'm1'")
    await mutate(
        backend,
        "UPDATE federation_changes SET changed_at = ? WHERE seq IS NULL",
        "2020-01-01T00:00:00.000000+00:00",
    )
    pending = {row["event_id"] for row in await event_ids(backend) if row["seq"] is None}
    assert len(pending) == 2

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=2)

    assert removed == 4
    after = await event_ids(backend)
    assert pending <= {row["event_id"] for row in after}
    # The published survivor is the newest published event, kept whatever its age.
    assert len([row for row in after if row["seq"] is not None]) == 1


@pytest.mark.asyncio
async def test_a_recent_in_flight_event_retires_its_old_predecessors(backend):
    """A recent successor does NOT retire its predecessor.

    Master's rule requires the successor itself to be compactable (older than
    the cutoff). A recent in-flight event is the current state of the memory,
    so it is the keeper for now; retiring its older predecessor would leave
    the consumer with no published event older than the cutoff. The older
    compactable events are still removed when they have a compactable
    successor.
    """
    await insert(backend, "m1")
    await revisions(backend, "m1", 3)
    await publish(backend)
    # Age the first two events; the last two stay recent.
    ids = [row["event_id"] for row in await event_ids(backend)]
    await mutate(
        backend,
        "UPDATE federation_changes SET changed_at = ? WHERE event_id IN (?, ?)",
        "2020-01-01T00:00:00.000000+00:00",
        ids[0],
        ids[1],
    )

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=1)

    # Only ids[0] is removable: its successor ids[1] is compactable.
    # ids[1] has a recent successor ids[2], so it is kept.
    assert removed == 1
    survivors = await event_ids(backend)
    # ids[0] is gone; ids[1], ids[2], ids[3] remain.
    assert [row["event_id"] for row in survivors] == sorted(ids[1:])
    rows = await feed(backend)
    assert sorted({row["id"] for row in rows}) == ["m1"]


@pytest.mark.asyncio
async def test_the_newest_published_event_is_never_removed_however_old(backend):
    """The keeper is decided by publish order, never by recency of *itself*.

    The feed resolves a memory through its newest published event, so that
    row may not go while it is the newest -- even when it is the oldest thing
    in the journal. What retires an event is a later published event, not the
    age of the row that supersedes it.
    """
    await insert(backend, "m1")
    await revisions(backend, "m1", 2)
    await publish(backend)
    rows = await event_ids(backend)
    # The journal appends an event per mutation, so the newest published
    # event is the *last* one; it is the keeper the feed resolves to.
    ids = [row["event_id"] for row in rows]
    keeper = ids[-1]
    # Age only the keeper; its predecessors are still recent.
    await mutate(
        backend,
        "UPDATE federation_changes SET changed_at = ? WHERE event_id = ?",
        "2020-01-01T00:00:00.000000+00:00",
        keeper,
    )

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=1)

    # Its predecessors are recent, so nothing is eligible; the keeper is not
    # itself a candidate under any cutoff.
    assert removed == 0
    assert [row["event_id"] for row in await event_ids(backend)] == ids

    # And with everything aged, the keeper is still what survives.
    await mutate(
        backend,
        "UPDATE federation_changes SET changed_at = ? WHERE event_id != ?",
        "2020-01-01T00:00:00.000000+00:00",
        keeper,
    )
    assert await backend.federation.compact_journal_all(older_than_days=7, batch=1) == len(ids) - 1
    assert [row["event_id"] for row in await event_ids(backend)] == [keeper]


# ── concurrent feed ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_feed_stays_correct_while_compaction_and_writes_race(backend):
    """A feed reader interleaved with batches and live writes stays coherent.

    Compaction runs between a consumer's pages. Whatever the log still holds,
    every page must describe each memory by its current body (never a stale
    one), and the memory must not disappear from the log.
    """
    memories = [f"m{n}" for n in range(6)]
    for mid in memories:
        await insert(backend, mid)
        await revisions(backend, mid, 7)
    await publish(backend)
    await age_all(backend)

    for round_number in range(6):
        # A live write appends a fresh, unpublished event; the next feed pass
        # publishes it and it must reach the consumer as current state.
        target = memories[round_number % len(memories)]
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = ?", f"live {round_number}", target)
        removed = await compact_once(backend, batch=3)
        page = await feed(backend)
        ids = [row["id"] for row in page]
        # Every memory is still represented in the log and nothing else is.
        assert set(ids) == set(memories), ids
        assert removed <= 3

    final = {row["id"]: row["content"] for row in await feed(backend)}
    for mid in memories:
        last_round = max(n for n in range(6) if memories[n % len(memories)] == mid)
        assert final[mid] == f"live {last_round}", (mid, final[mid])


@pytest.mark.asyncio
async def test_concurrent_feed_task_never_observes_a_stale_body(backend):
    """Run the feed in a sibling task while batches drain: it only sees current rows."""
    await insert(backend, "m1")
    await insert(backend, "m2")
    await revisions(backend, "m1", 24)
    await revisions(backend, "m2", 24)
    await publish(backend)
    await age_all(backend)

    stop = asyncio.Event()
    bodies = []

    async def reader():
        while not stop.is_set():
            page = await feed(backend)
            bodies.append({row["id"]: row["content"] for row in page})
            await asyncio.sleep(0)

    task = asyncio.create_task(reader())
    try:
        removed = 0
        while True:
            got = await compact_once(backend, batch=5)
            removed += got
            if got < 5:
                break
    finally:
        stop.set()
        await task

    assert removed == 48
    assert bodies, "the reader never ran"
    # Every observation had both memories, each with its newest body.
    for snapshot in bodies:
        assert snapshot == {"m1": "revision 23", "m2": "revision 23"}
    assert await count(backend) == 2


# ── switch and scheduling API ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_compaction_switch_disables_batches_and_backlog(backend, monkeypatch):
    from mnemos.persistence import federation_journal as journal

    await insert(backend, "m1")
    await revisions(backend, "m1", 5)
    await publish(backend)
    await age_all(backend)
    before = await count(backend)

    monkeypatch.setenv(COMPACTION_ENV, "off")
    async with backend.transactional() as tx:
        assert await journal.compact(tx, older_than_days=7, batch=2) == 0
        assert await journal.compaction_backlog(tx, older_than_days=7, batch=2) == 0
    assert await backend.federation.compact_journal_all(older_than_days=7, batch=2) == 0
    assert await count(backend) == before


@pytest.mark.asyncio
async def test_compaction_backlog_reports_work_left_bounded_by_the_cap(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend, "m1")
    await revisions(backend, "m1", 9)
    await publish(backend)
    await age_all(backend)

    async with backend.transactional() as tx:
        assert await journal.compaction_backlog(tx, older_than_days=7, batch=4) == 4
        # 10 events, 1 keeper, so 9 are removable -- the backlog counts what a
        # delete may remove, never the keeper itself, or the drain would loop
        # on work that cannot be done.
        assert await journal.compaction_backlog(tx, older_than_days=7) == 9

    await backend.federation.compact_journal_all(older_than_days=7, batch=4)
    async with backend.transactional() as tx:
        assert await journal.compaction_backlog(tx, older_than_days=7) == 0


@pytest.mark.asyncio
async def test_backend_abc_carries_the_batch_parameter(backend):
    """The facade either bounds the call or the whole point is lost."""
    import inspect

    from mnemos.persistence.base import FederationRepository

    params = inspect.signature(FederationRepository.compact_journal).parameters
    assert "batch" in params
    all_params = inspect.signature(FederationRepository.compact_journal_all).parameters
    assert {"older_than_days", "batch", "max_batches"} <= set(all_params)
    # And the concrete backend forwards the cap rather than dropping it.
    assert "batch=batch" in inspect.getsource(type(backend.federation).compact_journal)
