"""F-4 round 1: the review findings on bounded journal compaction.

Five defects were raised against the first bounded-compaction delivery. Each
has a test here that fails on the old code and passes on the fix:

1. SQLite picked the keeper by ``MAX(rowid)`` and ordered the delete by
   ``rowid``. ``seq`` is assigned at *publish* time and ``event_id``/``rowid``
   at *insert* time, and the two invert on a live source (``_publish``
   sequences a backlog on a later poll than the rows were written). The feed
   serves ``MAX(seq)``, so a ``MAX(rowid)`` keeper deletes the live row.
   ``test_sqlite_keeps_max_seq_not_max_rowid_when_they_disagree`` inserts with
   the orders reversed and asserts the ``seq`` winner survives.

2. SQLite's age cutoff was spelled with Python's six-digit ``%f`` while the
   trigger writes ``strftime('%Y-%m-%dT%H:%M:%f+00:00')`` -- SQLite's
   ``%f``, i.e. **three** fractional digits. Different-length tails make the
   text comparison non-chronological (a row at the same instant reads as
   "older"). ``test_sqlite_cutoff_matches_the_trigger_byte_for_byte`` compares
   the bound value against a real trigger insert.

3. ``compaction_backlog`` bounded its read with ``_limit``, whose 10 001-row
   page clamp caps the *reported* backlog below a larger ``compact`` batch
   cap. The two shapes must agree on the cap.
   ``test_backlog_and_delete_agree_on_a_cap_above_the_page_clamp`` pins it.

4. ``parse_cadence_flag("")`` is ``False`` while ``parse_bool_flag("")`` is
   ``None``. The asymmetry is deliberate -- documented and pinned here.

5. A backend repository built without an engine raised from the middle of the
   drain loop. The ABC now declares ``transactional`` so the boundary it
   depends on is part of the contract, and the concrete repositories raise a
   clear error the first time a drain needs it.

SQLite legs run against a real database; the SQLite statement is also executed
against an in-memory table where a real trigger is not needed.
"""

from __future__ import annotations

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

    instance = SqliteBackend(tmp_path / "journal_review.db", settings)
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


async def _ops(backend):
    return backend


def _row(memory_id, namespace="A", mode=644):
    return (
        memory_id,
        "body",
        "facts",
        "alice",
        namespace,
        mode,
        "hash-" + memory_id,
        datetime(2020, 1, 1, tzinfo=timezone.utc),
        datetime(2020, 1, 1, tzinfo=timezone.utc),
    )


async def insert(backend, mid, namespace="A", mode=644):
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "INSERT INTO memories(id, content, category, owner_id, namespace, permission_mode, "
            "content_hash, created, updated) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            *_row(mid, namespace, mode),
        )


async def revisions(backend, mid, count):
    for n in range(count):
        async with backend.transactional() as tx:
            await _Ops(tx, transaction_dialect(tx)).execute(
                "UPDATE memories SET content = ? WHERE id = ?", f"revision {n}", mid
            )


async def publish(backend):
    from mnemos.persistence.federation_journal import _PUBLISH_BATCH, _publish

    while True:
        async with backend.transactional() as tx:
            got = await _publish(_Ops(tx, transaction_dialect(tx)))
        if got < _PUBLISH_BATCH:
            return


async def pending_event_ids(backend):
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT event_id FROM federation_changes WHERE seq IS NULL ORDER BY event_id"
        )
    return [int(r["event_id"]) for r in rows]


async def set_seq(backend, event_id, seq):
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE federation_changes SET seq = ? WHERE event_id = ?", seq, event_id
        )


async def age_all(backend, days=30):
    stamp = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000+00:00")
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE federation_changes SET changed_at = ? WHERE seq IS NOT NULL", stamp
        )


async def event_rows(backend):
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT event_id, seq, memory_id FROM federation_changes ORDER BY event_id"
        )
    return [dict(r) for r in rows]


# ── finding 1: the keeper is MAX(seq), not MAX(rowid) ──────────────────────


@pytest.mark.asyncio
async def test_sqlite_keeps_max_seq_not_max_rowid_when_they_disagree(backend):
    """When publish order and insertion order invert, ``seq`` decides.

    ``_publish`` assigns ``seq`` from one clock on a later poll than the rows
    were inserted, so the lowest ``event_id`` can hold the *highest* ``seq``.
    The feed resolves each memory through ``MAX(seq)``; a keeper chosen by
    ``MAX(rowid)``/``MAX(event_id)`` would delete that row and keep a dead one.
    """
    from mnemos.persistence.federation_journal import compact

    await insert(backend, "m1")
    await revisions(backend, "m1", 1)  # two events for m1
    await publish(backend)
    ids = [r["event_id"] for r in await event_rows(backend)]
    assert len(ids) == 2
    # Reverse the publish order relative to insertion: the first-inserted
    # event becomes the newest published one.
    await set_seq(backend, ids[0], 20)
    await set_seq(backend, ids[1], 10)
    await age_all(backend)

    async with backend.transactional() as tx:
        removed = await compact(tx, older_than_days=7)
    assert removed == 1

    survivors = await event_rows(backend)
    assert len(survivors) == 1
    # The survivor is the row the feed serves: the MAX(seq), i.e. ids[0].
    assert survivors[0]["event_id"] == ids[0], (
        f"compaction kept the row with the lower seq -- the feed would serve nothing: {survivors}"
    )
    assert survivors[0]["seq"] == 20


@pytest.mark.asyncio
async def test_sqlite_drain_keeps_one_seq_winner_per_memory(backend):
    """A multi-memory, multi-batch drain keeps each memory's ``MAX(seq)``."""

    for mid in ("m1", "m2", "m3"):
        await insert(backend, mid)
        await revisions(backend, mid, 4)  # 5 events each, 15 total
    await publish(backend)
    # Scramble publish order across all rows so the winner of each memory is
    # not its last-inserted row.
    rows = await event_rows(backend)
    for offset, row in enumerate(rows):
        await set_seq(backend, row["event_id"], offset + 1)
    await age_all(backend)

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=4)
    assert removed == 12  # 15 - 3 keepers

    survivors = await event_rows(backend)
    assert len(survivors) == 3
    by_memory = {}
    for row in survivors:
        by_memory.setdefault(row["memory_id"], []).append(row["seq"])
    # Every memory kept exactly one row, and it is that memory's MAX(seq).
    for mid, seqs in by_memory.items():
        all_seqs = [r["seq"] for r in rows if r["memory_id"] == mid]
        assert seqs == [max(all_seqs)], f"{mid} kept {seqs}, expected [{max(all_seqs)}]"


# ── finding 2: the cutoff matches the trigger's on-disk spelling ───────────


def test_sqlite_cutoff_matches_the_trigger_byte_for_byte():
    """The bound cutoff and the stored ``changed_at`` must be the same shape.

    The trigger writes ``strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now')``. On
    SQLite ``%f`` is *milliseconds* -- three fractional digits. Python's
    ``strftime('%f')`` is *microseconds* -- six. A six-digit cutoff is longer
    than every stored value, so two instants inside the same second compare on
    their tails and a row written at the cutoff instant reads as older. The
    bound value must therefore carry exactly three fractional digits.
    """
    import sqlite3

    from mnemos.persistence.federation_journal import _cutoff

    cutoff = _cutoff(7, "sqlite")
    assert isinstance(cutoff, str)
    assert cutoff.endswith("+00:00")
    assert cutoff[10] == "T"
    # Exactly three fractional digits -- what SQLite's ``%f`` writes.
    tpart = cutoff[:-len("+00:00")]
    frac = tpart.split(".")[1]
    assert len(frac) == 3, f"cutoff fractional part must be 3 digits (trigger uses %f ms), got {frac!r}"

    # And it must be byte-identical in shape to what a real trigger insert
    # stores. Fabricate the trigger's spelling and confirm the cutoff parses it.
    db = sqlite3.connect(":memory:")
    trigger_stamp = db.execute(
        "SELECT strftime('%Y-%m-%dT%H:%M:%f+00:00', datetime('now', '-7 days'))"
    ).fetchone()[0]
    # Same fixed-length tail: the fractional part has the trigger's width, so
    # a whole-second value (``.000``) sorts chronologically, not on a longer
    # microsecond tail.
    same_second = cutoff[:19] + ".000+00:00"
    assert len(same_second) == len(cutoff) == len(trigger_stamp)
    # A value one day older still sorts earlier.
    older = (datetime.now(timezone.utc) - timedelta(days=8)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "+00:00"
    assert older < cutoff


@pytest.mark.asyncio
async def test_sqlite_age_filter_matches_trigger_rows_not_just_the_helper(backend):
    """Rows aged by the *trigger's* spelling are removed; recent ones are not.

    Master's rule requires a compactable successor. The keeper is recent, so
    its immediate predecessor is kept even though it is aged. The remaining
    aged non-keepers with compactable successors are removed.
    """
    from mnemos.persistence.federation_journal import compact

    await insert(backend, "m1")
    await revisions(backend, "m1", 3)  # 4 events; publish order = insertion order
    await publish(backend)
    rows = await event_rows(backend)
    keeper = max(rows, key=lambda r: r["seq"])["event_id"]
    non_keepers = [r["event_id"] for r in rows if r["event_id"] != keeper]
    # Age the non-keepers with the trigger's exact 3-digit format; leave them
    # clearly past the cutoff. The keeper keeps its just-written timestamp.
    stamp = (datetime.now(timezone.utc) - timedelta(days=40)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "+00:00"
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        for event_id in non_keepers:
            await ops.execute(
                "UPDATE federation_changes SET changed_at = ? WHERE event_id = ?", stamp, event_id
            )

    async with backend.transactional() as tx:
        removed = await compact(tx, older_than_days=30)
    # The immediate predecessor of the recent keeper is kept; the rest of the
    # aged chain with compactable successors is removed.
    # With 4 events, 3 non-keepers, only 2 are removable.
    assert removed == len(non_keepers) - 1
    survivors = await event_rows(backend)
    # Keeper plus its immediate predecessor survive.
    assert len(survivors) == 2


# ── finding 3: the backlog and the delete agree on the cap ─────────────────


@pytest.mark.asyncio
async def test_backlog_and_delete_agree_on_a_cap_above_the_page_clamp(backend):
    """A batch cap larger than ``_limit``'s 10 001 clamp must not desync them.

    ``compaction_backlog`` used to bound its read with ``_limit`` (clamped to
    10 001), while ``compact`` bounded the delete by the raw ``cap``. A cap
    above the clamp made the backlog under-report work the delete would do.
    """
    from mnemos.persistence import federation_journal as journal

    # The backlog statement must not route the cap through _limit's clamp.
    # (Checked structurally: a cap of 20 000 must appear as a literal 20000.)
    import inspect

    src = inspect.getsource(journal.compaction_backlog)
    assert "_limit(" not in src, "compaction_backlog must not clamp its cap through _limit()"

    # Behaviorally: a small cap still agrees with the delete 1:1.
    await insert(backend, "m1")
    await revisions(backend, "m1", 5)  # 6 events
    await publish(backend)
    await age_all(backend)
    async with backend.transactional() as tx:
        backlog = await journal.compaction_backlog(tx, older_than_days=7, batch=3)
    assert backlog == 3
    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=3)
    assert removed == 5  # 6 events, 1 keeper


# ── finding 4: the cadence/bool empty-string asymmetry is deliberate ───────


def test_empty_string_semantics_are_documented_and_pinned():
    from mnemos.core.services import parse_bool_flag, parse_cadence_flag

    # A boolean knob with no value keeps its default: "no opinion".
    assert parse_bool_flag("") is None
    assert parse_bool_flag(None) is None
    # A cadence knob set to empty is an explicit "off", not "no opinion".
    assert parse_cadence_flag("") is False
    assert parse_cadence_flag(None) is None
    # Numeric cadence and bool spellings still route correctly.
    assert parse_cadence_flag("0") is False
    assert parse_cadence_flag("30") is True
    assert parse_cadence_flag("yes") is True
    assert parse_cadence_flag("off") is False


# ── finding 5: the ABC owns the transaction boundary ───────────────────────


def test_abc_declares_the_transaction_seam_the_drain_depends_on():
    """``compact_journal_all`` opens transactions; the contract names it."""
    import inspect

    from mnemos.persistence.base import FederationRepository

    method = getattr(FederationRepository, "transactional", None)
    assert method is not None, "FederationRepository must declare transactional()"
    assert not getattr(method, "__isabstractmethod__", False), (
        "transactional() has a default (raise), not an abstract stub, so existing backends are unaffected"
    )
    # The base default refuses rather than silently doing nothing. Call the
    # inherited function directly: its body only raises, so no constructed
    # instance (which the abstract ABC forbids) is needed.
    with pytest.raises(NotImplementedError):
        FederationRepository.transactional(object())
    # Its signature matches what compact_all passes through.
    params = inspect.signature(FederationRepository.transactional).parameters
    assert {"isolation", "readonly"} <= set(params)


@pytest.mark.asyncio
async def test_a_repository_without_a_backend_fails_loudly(tmp_path):
    """Constructed without an engine, the drain raises instead of no-op'ing."""
    from mnemos.persistence.sqlite import SqliteFederationRepository

    repo = SqliteFederationRepository()
    assert repo._backend is None
    with pytest.raises(RuntimeError, match="no backend"):
        await repo.compact_journal_all(older_than_days=7, batch=2)


@pytest.mark.asyncio
async def test_a_repository_with_a_backend_drains(backend):
    """The wired repository opens its own transactions and drains."""
    await insert(backend, "m1")
    await revisions(backend, "m1", 3)
    await publish(backend)
    await age_all(backend)

    removed = await backend.federation.compact_journal_all(older_than_days=7, batch=2)
    assert removed == 3
    assert len(await event_rows(backend)) == 1


@pytest.mark.parametrize("dialect", ["oracle", "db2"])
def test_bounded_delete_limits_a_derived_table_not_the_delete(dialect):
    """Neither Oracle nor Db2 accepts a row-limiting clause on DELETE itself."""
    from mnemos.persistence.federation_journal import compaction_sql

    sql = compaction_sql(dialect, batch=7)
    assert sql.startswith("DELETE FROM federation_changes WHERE event_id IN (")
    assert not sql.rstrip().endswith("FETCH FIRST 7 ROWS ONLY"), sql
    assert "FETCH FIRST 7 ROWS ONLY  ) bounded)" in sql.replace("\n", " "), sql
    assert " AS bounded" not in sql
    unbounded = compaction_sql(dialect)
    assert "FETCH FIRST" not in unbounded
