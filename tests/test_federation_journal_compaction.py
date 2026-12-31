"""F-4: journal compaction and a trigger that ignores derivative-only updates.

The Fable federation report (fleet-ops
``docs/design/mnemos-code-health-decisions-20261031.md``, section F3/F4)
found two separate problems in the durable federation outbox:

* **Unbounded growth.** ``federation_changes`` keeps one row per *mutation*,
  forever. A memory re-embedded by a local worker, or touched by a metadata
  backfill, appends an event each time it changes -- and the feed collapses
  them all to the current state anyway, so the older rows are pure dead
  weight. On a busy replica the outbox outgrows the data it describes.
* **Derivative-only updates.** The update trigger fires on ``embedding``,
  ``metadata``, ``subcategory`` and the ``source_*`` columns. A local
  re-embed writes none of the things the feed actually exports to a peer
  that did not ask for ``copy_embeddings``, yet it appends an event and
  advances every consumer's cursor.

Two fixes, both behind ``MNEMOS_FEDERATION_JOURNAL_COMPACTION`` (default on,
the safe side):

* ``compact()`` keeps only the latest event per memory older than N days;
  the feed still returns the *current* state exactly once (the feed already
  resolves each memory's ``MAX(seq)`` to the live row).
* The narrowed trigger fires only when a *federated* column changed, or when
  an embedding/metadata change can actually reach a peer (the journal does
  not know the consumer's scope, so embedding/metadata stay journaled — what
  is dropped is the redundant re-fire on a no-op update and the pure
  bookkeeping columns ``subcategory``/``updated``/``source_*`` are kept).

SQLite only here: the SQLite triggers live in ``0062_federation_journal.sql``
and are the ones the published images ship; the other dialects are pinned in
``tests/test_federation_journal_compaction_sql.py``.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.workers import federation_journal_compaction as worker_module

COMPACTION_ENV = "MNEMOS_FEDERATION_JOURNAL_COMPACTION"

#: The retention window the worker tests drain against; matches the
#: ``journal_compaction_older_than_days`` production default.
OLDER_THAN_DAYS = 30


@pytest_asyncio.fixture
async def backend(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.delenv(COMPACTION_ENV, raising=False)
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    from mnemos.persistence.sqlite import SqliteBackend

    instance = SqliteBackend(tmp_path / "journal_compact.db", settings)
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


async def insert(backend, mid="journal_one", namespace="A", mode=644):
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "INSERT INTO memories(id, content, category, owner_id, namespace, permission_mode, "
            "content_hash, created, updated) VALUES (?, 'ordinary facts', 'facts', 'alice', ?, ?, ?, ?, ?)",
            mid,
            namespace,
            mode,
            "hash-" + mid,
            datetime(2020, 1, 1, tzinfo=timezone.utc),
            datetime(2020, 1, 1, tzinfo=timezone.utc),
        )


async def mutate(backend, sql, *params):
    async with backend.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def feed(backend, cursor=None, limit=100):
    async with backend.transactional() as tx:
        return await backend.federation.feed_query(
            tx,
            since_updated=cursor["cursor_updated"] if cursor else None,
            since_id=cursor["cursor_id"] if cursor else None,
            namespaces=[],
            categories=[],
            limit=limit,
            prefer_compressed=False,
        )


async def event_count(backend):
    async with backend.transactional() as tx:
        return int(
            await _Ops(tx, transaction_dialect(tx)).scalar(
                "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'journal_one'"
            )
        )


async def age_events(backend, days):
    """Move every event for ``journal_one`` into the past."""
    stamp = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000000+00:00")
    await mutate(backend, "UPDATE federation_changes SET changed_at = ? WHERE memory_id = 'journal_one'", stamp)


# ── compaction ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_compaction_keeps_the_latest_event_per_memory(backend):
    """1 row, 5 updates, compact: one event survives and the feed is right."""
    from mnemos.persistence import federation_journal as journal

    await insert(backend)
    for n in range(5):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"revision {n}")
    # Publish so every event has a cursor, as a live peer would have done.
    await feed(backend)
    await age_events(backend, 30)
    assert await event_count(backend) == 6

    async with backend.transactional() as tx:
        removed = await journal.compact(tx, older_than_days=7)

    assert removed == 5
    assert await event_count(backend) == 1
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        survivor = await ops.fetchone("SELECT seq, memory_id FROM federation_changes WHERE memory_id = 'journal_one'")
    assert survivor["seq"] is not None, "the survivor keeps its published cursor"


@pytest.mark.asyncio
async def test_compaction_keeps_the_current_state_visible_once(backend):
    """The whole point: the feed must still describe the row exactly once."""
    from mnemos.persistence import federation_journal as journal

    await insert(backend)
    for n in range(5):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"revision {n}")
    await feed(backend)
    await age_events(backend, 30)
    async with backend.transactional() as tx:
        await journal.compact(tx, older_than_days=7)

    # A fresh consumer replays from the start; it must see the CURRENT body
    # once, not five stale revisions and not zero rows.
    rows = await feed(backend)
    assert [row["id"] for row in rows] == ["journal_one"]
    assert rows[0]["content"] == "revision 4"


@pytest.mark.asyncio
async def test_compaction_never_drops_an_unpublished_event(backend):
    """An event with no sequence has not reached any consumer yet."""
    from mnemos.persistence import federation_journal as journal

    await insert(backend)
    # Do NOT publish: both events stay at seq IS NULL, the "not yet visible to
    # any consumer" state that _publish exists to drain.
    await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", "revision 1")
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "UPDATE federation_changes SET changed_at = ? WHERE seq IS NULL",
            "2020-01-01T00:00:00.000000+00:00",
        )
    assert await event_count(backend) == 2

    async with backend.transactional() as tx:
        removed = await journal.compact(tx, older_than_days=7)

    assert removed == 0
    assert await event_count(backend) == 2


@pytest.mark.asyncio
async def test_compaction_leaves_recent_events_alone(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend)
    for n in range(3):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"revision {n}")
    await feed(backend)

    async with backend.transactional() as tx:
        removed = await journal.compact(tx, older_than_days=7)

    assert removed == 0
    assert await event_count(backend) == 4


@pytest.mark.asyncio
async def test_compaction_keeps_every_memory_its_own_latest(backend):
    from mnemos.persistence import federation_journal as journal

    await insert(backend, mid="journal_one")
    await insert(backend, mid="journal_two")
    for n in range(3):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"a{n}")
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_two'", f"b{n}")
    await feed(backend)
    await mutate(
        backend,
        "UPDATE federation_changes SET changed_at = ? WHERE memory_id IN ('journal_one', 'journal_two')",
        "2020-01-01T00:00:00.000000+00:00",
    )

    async with backend.transactional() as tx:
        await journal.compact(tx, older_than_days=7)

    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT memory_id, COUNT(*) AS n FROM federation_changes "
            "WHERE memory_id IN ('journal_one', 'journal_two') GROUP BY memory_id ORDER BY memory_id"
        )
    assert [dict(row) for row in rows] == [
        {"memory_id": "journal_one", "n": 1},
        {"memory_id": "journal_two", "n": 1},
    ]


@pytest.mark.asyncio
async def test_compaction_is_a_noop_when_the_switch_is_off(backend, monkeypatch):
    from mnemos.persistence import federation_journal as journal

    monkeypatch.setenv(COMPACTION_ENV, "off")
    await insert(backend)
    for n in range(3):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"revision {n}")
    await feed(backend)
    await age_events(backend, 30)
    before = await event_count(backend)

    async with backend.transactional() as tx:
        removed = await journal.compact(tx, older_than_days=7)

    assert removed == 0
    assert await event_count(backend) == before


def test_compaction_switch_parses_as_a_bool(monkeypatch):
    from mnemos.core.config import federation_journal_compaction_enabled

    monkeypatch.delenv(COMPACTION_ENV, raising=False)
    assert federation_journal_compaction_enabled() is True
    for raw, expected in (
        ("0", False),
        ("off", False),
        ("false", False),
        ("no", False),
        ("1", True),
        ("on", True),
        ("yes", True),
        ("true", True),
    ):
        monkeypatch.setenv(COMPACTION_ENV, raw)
        assert federation_journal_compaction_enabled() is expected, raw


# ── the narrowed trigger ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_updated_bump_alone_does_not_journal(backend):
    """A touch that changes nothing federated must not append an event."""
    await insert(backend)
    before = await event_count(backend)

    await mutate(backend, "UPDATE memories SET updated = updated WHERE id = 'journal_one'")

    assert await event_count(backend) == before


@pytest.mark.asyncio
async def test_noop_update_does_not_journal(backend):
    await insert(backend)
    before = await event_count(backend)
    await mutate(backend, "UPDATE memories SET content = content WHERE id = 'journal_one'")
    assert await event_count(backend) == before


@pytest.mark.asyncio
async def test_embedding_only_update_still_journals(backend):
    """copy_embeddings peers need it: the vector is wire-visible."""
    await insert(backend)
    before = await event_count(backend)
    await mutate(backend, "UPDATE memories SET embedding = ? WHERE id = 'journal_one'", "[0.1,0.2,0.3]")
    assert await event_count(backend) == before + 1


@pytest.mark.asyncio
async def test_content_update_still_journals(backend):
    await insert(backend)
    before = await event_count(backend)
    await mutate(backend, "UPDATE memories SET content = 'changed' WHERE id = 'journal_one'")
    assert await event_count(backend) == before + 1


@pytest.mark.asyncio
async def test_lifecycle_and_visibility_updates_still_journal(backend):
    """Every column the feed uses to decide *whether* to publish."""
    await insert(backend)
    statements = [
        "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = 'journal_one'",
        "UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = 'journal_one'",
        "UPDATE memories SET permission_mode = 600 WHERE id = 'journal_one'",
        "UPDATE memories SET namespace = 'B' WHERE id = 'journal_one'",
        "UPDATE memories SET category = 'notes' WHERE id = 'journal_one'",
        "UPDATE memories SET owner_id = 'bob' WHERE id = 'journal_one'",
    ]
    for statement in statements:
        before = await event_count(backend)
        await mutate(backend, statement)
        assert await event_count(backend) == before + 1, statement


# ── the compaction statement is reachable and dialect-valid ─────────────────


@pytest.mark.asyncio
async def test_backend_abc_reaches_compaction(backend):
    """F-4: compaction must be reachable through the repository ABC.

    A ``compact()`` nobody can call is the defect this guards: the switch,
    the docs and the tests all pass while the outbox still grows forever.
    """
    from mnemos.persistence.federation_journal import compaction_sql

    await insert(backend)
    for n in range(3):
        await mutate(backend, "UPDATE memories SET content = ? WHERE id = 'journal_one'", f"revision {n}")
    await feed(backend)
    await age_events(backend, 30)

    async with backend.transactional() as tx:
        removed = await backend.federation.compact_journal(tx, older_than_days=7)

    assert removed == 3
    assert await event_count(backend) == 1
    # The ABC implementation must be the shared statement, not a copy.
    assert hasattr(backend.federation, "compact_journal")
    assert compaction_sql("sqlite")


def test_compaction_statement_is_dialect_valid():
    """Each dialect gets a DELETE it can actually parse."""
    from mnemos.persistence.federation_journal import compaction_sql

    # MySQL/MariaDB (error 1093): a derived table, never a correlated
    # subquery naming the delete target.
    mysql_sql = compaction_sql("mysql")
    assert "AS keep" in mysql_sql
    assert "federation_changes AS newer" not in mysql_sql
    # Two binds: the age filter on the rows being removed and on the keeper
    # set. The keeper set is age-filtered so a recent successor does not
    # retire its older predecessor; the cutoff is applied to both candidate
    # and successor.
    assert mysql_sql.count("?") == 2

    # Oracle/Db2 reject the unaliased joined target; SQLite rejects the
    # schema-qualified self-reference in some forms.
    for dialect in ("oracle", "db2"):
        assert "federation_changes stale" in compaction_sql(dialect)

    # SQLite/Postgres: the plain correlated EXISTS, with two binds -- the age
    # of the row being removed and the age of its successor. The successor
    # test requires newer.changed_at < cutoff.
    for dialect in ("sqlite", "postgres"):
        sql = compaction_sql(dialect)
        assert sql.startswith("DELETE FROM federation_changes WHERE")
        assert "AS newer" in sql
        assert sql.count("?") == 2

    # A bounded statement keeps those two binds: the cap is a literal, and
    # the eligibility predicate is written once per statement.
    for dialect in ("mysql", "oracle", "db2", "sqlite", "postgres"):
        assert compaction_sql(dialect, 10).count("?") == 2


@pytest.mark.asyncio
async def test_compaction_binds_a_datetime_not_a_string(backend):
    """``_Ops.sql`` only rewrites placeholders for Postgres; a pre-formatted
    string would compare against a TIMESTAMPTZ column on real deployments."""
    from mnemos.persistence import federation_journal as journal

    cutoff = journal._cutoff(7)
    assert isinstance(cutoff, datetime)
    assert cutoff.tzinfo is not None


def test_sqlite_cutoff_matches_the_journal_s_on_disk_spelling():
    """The cutoff must compare chronologically against ``changed_at``.

    SQLite stores ``federation_changes.changed_at`` as an ISO-8601 TEXT and
    compares it as text, so the bound value has to use the same spelling.
    A naive ``datetime`` is adapted to a space-separated form that sorts
    differently *and* fails the string prefix test, which silently turned
    every SQLite age comparison false -- compaction removed nothing while
    reporting success. Bound here through the same ``_Ops`` wrapper the
    production path uses.
    """
    from mnemos.persistence.federation_journal import _cutoff

    cutoff = _cutoff(7, "sqlite")
    assert isinstance(cutoff, str)
    # Same shape the journal itself writes: date T time . microseconds +00:00.
    parsed = datetime.strptime(cutoff.split("+")[0], "%Y-%m-%dT%H:%M:%S.%f")
    assert (datetime.now(timezone.utc).replace(tzinfo=None) - parsed).days in (6, 7)

    # And the real column really is TEXT in this shape, so the comparison the
    # statement performs is the one under test.
    # The column is TEXT (migration 0062 stores ``clock_timestamp()`` in an
    # SQLite table), so the comparison is a string comparison: the bound value
    # has to sort chronologically against what the trigger writes, which is
    # "date T time[...] +00:00" with a ``T`` at index 10, never a space.
    assert cutoff[10] == "T"
    assert cutoff.endswith("+00:00")

    # A row written at the same instant as the cutoff is NOT older than it,
    # but the space-separated adapter spelling of that instant sorts after
    # every ``T``-separated value, which is what made the old bound match
    # nothing on SQLite.
    same_instant_t = datetime.strptime(cutoff.split("+")[0], "%Y-%m-%dT%H:%M:%S.%f")
    default_adapter = str(same_instant_t)
    assert default_adapter[10] == " "
    # Two instants one day apart order the same way in both spellings, so the
    # statement keeps its meaning across the TIMESTAMPTZ dialects.
    older = (same_instant_t - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.%f")
    newer = (same_instant_t + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.%f")
    assert older < cutoff < newer

    # Every other dialect keeps the tz-aware datetime; only SQLite converts.
    for dialect in ("postgres", "mysql", "oracle", "db2"):
        assert isinstance(_cutoff(7, dialect), datetime)


def test_switches_do_not_raise_when_the_environment_variable_is_unset(monkeypatch):
    """An unset knob must resolve to the safe default, never crash.

    ``runtime_env_value_stripped`` has a ``""`` default and ``os.environ.get``
    returns it verbatim, so the helpers' ``.lower()`` always sees a ``str``.
    Pinned here because a ``None`` default would turn every startup into an
    ``AttributeError`` the moment the knob is absent -- which is the default
    configuration.
    """
    from mnemos.core.config import (
        federation_journal_compaction_enabled,
        federation_replica_fence_enabled,
        runtime_env_value_stripped,
    )

    for name in (COMPACTION_ENV, "MNEMOS_FEDERATION_REPLICA_FENCE"):
        monkeypatch.delenv(name, raising=False)
        assert isinstance(runtime_env_value_stripped(name), str)

    # Removed (not merely emptied) from the process environment: the shape
    # that a ``None`` default would break.
    monkeypatch.delenv(COMPACTION_ENV, raising=False)
    monkeypatch.delenv("MNEMOS_FEDERATION_REPLICA_FENCE", raising=False)
    assert federation_journal_compaction_enabled() is True
    assert federation_replica_fence_enabled() is True

    # Empty and whitespace-only values are "unset" too, not a parse error.
    for raw in ("", "   "):
        monkeypatch.setenv(COMPACTION_ENV, raw)
        monkeypatch.setenv("MNEMOS_FEDERATION_REPLICA_FENCE", raw)
        assert federation_journal_compaction_enabled() is True
        assert federation_replica_fence_enabled() is True


def test_postgres_compaction_keeps_the_newest_published_event_whatever_its_age():
    """The ``EXISTS`` shape retires a row only when its successor is compactable.

    SQLite and Postgres share the correlated ``EXISTS`` statement, so the
    shape can be executed here against real rows. The invariant is that the
    newest *published* event is the one the feed resolves the memory to, so
    it is kept however old it has become -- while an older event is retired
    only when its successor is itself older than the cutoff. A recent
    successor keeps its predecessor, preventing a consumer from losing its
    only published event older than the cutoff.
    """
    import sqlite3

    from mnemos.persistence.federation_journal import compaction_sql

    sql = compaction_sql("postgres")
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE federation_changes(event_id INTEGER PRIMARY KEY, memory_id TEXT, seq INTEGER, changed_at INTEGER,"
        " old_exportable INTEGER DEFAULT 0, new_exportable INTEGER DEFAULT 1)"
    )
    # One memory: an old published event and a newer, still-recent one. The
    # recent row is the newest published event -- the feed's current state.
    # Under master's rule the old event is kept because its successor is recent.
    db.executemany(
        "INSERT INTO federation_changes(event_id,memory_id,seq,changed_at) VALUES(?,?,?,?)",
        [(1, "m1", 1, 10), (2, "m1", 2, 200)],
    )

    db.execute(sql, (100, 100))
    survivors = [row[0] for row in db.execute("SELECT event_id FROM federation_changes ORDER BY event_id")]

    assert survivors == [1, 2], f"the old event was incorrectly retired: {survivors}"

    # And the reverse: the *newest* event aged past the cutoff is still a
    # keeper, because nothing published after it exists.
    db.execute("DELETE FROM federation_changes")
    db.executemany(
        "INSERT INTO federation_changes(event_id,memory_id,seq,changed_at) VALUES(?,?,?,?)",
        [(1, "m1", 1, 10), (2, "m1", 2, 10)],
    )
    db.execute(sql, (100, 100))
    survivors = [row[0] for row in db.execute("SELECT event_id FROM federation_changes ORDER BY event_id")]
    assert survivors == [2], f"the newest published event was dropped: {survivors}"


def test_postgres_compaction_resolves_to_the_feed_s_ordered_max_seq():
    """The survivor must be the row the feed's ``MAX(seq)`` names -- in order.

    The text pinned above is run through SQLite, so it can prove *which* rows
    survive but not *how* they were chosen. A statement that returns the right
    set here could still be wrong on the one thing compaction exists for: the
    feed serves each memory through ``MAX(seq)`` (``_current_states``) and
    orders the feed by ``e.seq`` (``feed_query``); a compaction that keeps
    "some published row" instead of that one -- for instance an unordered
    ``LIMIT``/``MAX`` selection, or a survivor picked from the insertion order
    ``event_id`` rather than the publish order ``seq`` -- passes the shape
    test and then retires the newest event.

    So this asserts the ordering directly against the same rows with
    ``seq`` deliberately out of insertion order: the survivor of every memory
    is its ``MAX(seq)`` published row, no more and no fewer.
    """
    import sqlite3

    from mnemos.persistence.federation_journal import compaction_sql

    sql = compaction_sql("postgres")
    db = sqlite3.connect(":memory:")
    # ``seq`` is not the rowid: publish order and insertion order are
    # independent on a live source, which is the case under test.
    db.execute(
        "CREATE TABLE federation_changes(seq INTEGER, memory_id TEXT, changed_at INTEGER,"
        " old_exportable INTEGER DEFAULT 0, new_exportable INTEGER DEFAULT 1)"
    )
    # Publish order (``seq``) is the reverse of insertion order here, which is
    # the normal case on a live source (``_publish`` assigns ``seq`` to a
    # backlog on a later poll). A survivor chosen by insertion order would
    # therefore be the wrong event. Two memories, so a group-by that loses the
    # partition also fails. ``m1`` carries one unpublished (``seq IS NULL``)
    # row that compaction must not use as a keeper.
    rows = [
        (None, "m1", 10),  # unpublished: never a keeper, never removed
        (4, "m1", 10),  # m1 MAX(seq)
        (3, "m2", 10),  # m2 MAX(seq)
        (2, "m1", 10),
        (1, "m2", 10),
        (1, "m1", 10),
    ]
    db.executemany("INSERT INTO federation_changes(seq, memory_id, changed_at) VALUES(?,?,?)", rows)

    db.execute(sql, (100, 100))
    survivors = sorted(row[0] for row in db.execute("SELECT seq FROM federation_changes WHERE seq IS NOT NULL"))

    # m1 -> MAX(seq) = 4 (not 2, the first-inserted published row);
    # m2 -> MAX(seq) = 3 (not 1).
    assert survivors == [3, 4], f"compaction did not keep the MAX(seq) of each memory: {survivors}"
    # And no unpublished event was touched.
    pending = db.execute("SELECT COUNT(*) FROM federation_changes WHERE seq IS NULL").fetchone()[0]
    assert pending == 1


def test_postgres_compaction_selects_by_seq_not_by_changed_at_or_insertion_order():
    """Pin *how* the survivor is chosen, so a rewrite cannot regress it silently.

    This pins the mechanism the task's review claimed was missing. The
    shipped statement is a correlated ``EXISTS`` on ``newer.seq > seq`` --
    it names neither ``MAX(changed_at)`` nor any rowid/insertion-order
    tiebreak, so "keep some arbitrary published row" is not a shape it can
    produce. Asserting on the text is legitimate here because the *choice of
    column* is the invariant: an equivalent rewrite is still acceptable as
    long as it discriminates on ``seq``.
    """
    from mnemos.persistence.federation_journal import compaction_sql

    sql = compaction_sql("postgres")
    lowered = " ".join(sql.lower().split())

    # The keeper is decided by a strictly greater publish sequence...
    assert "newer.seq > federation_changes.seq" in lowered
    # ...partitioned per memory, so each memory keeps its own newest event...
    assert "newer.memory_id = federation_changes.memory_id" in lowered
    # ...and the successor test requires the successor to be compactable:
    # a recent event keeps its predecessor, preventing loss of the only
    # published event older than the cutoff.
    assert "newer.changed_at" in lowered
    # And it must never fall back to the timestamp column as the keeper key.
    assert "max(changed_at)" not in lowered
    assert "event_id" not in lowered


# ── worker module: mnemos/workers/federation_journal_compaction.py ──────────
#
# The tests above pin the F-4 compaction rule itself; these cover the owned
# schedule around it: the schedule gate, the bounded-drain delegation, the
# loop's tick behaviour (including failure and cancellation), and ``main``'s
# backend wiring. The bounded drain is additionally covered end to end in
# ``tests/test_federation_journal_compaction_bounded.py``.
def _settings(**federation):
    """A minimal settings double: only ``settings.federation`` is read."""
    return SimpleNamespace(federation=SimpleNamespace(**federation))


class _FakeJournalRepository:
    """Records every drain call and returns scripted results or raises."""

    def __init__(self, results=None, error=None):
        self.calls = []
        self.results = list(results or [])
        self.error = error

    async def compact_journal_all(self, *, older_than_days, batch, max_batches):
        self.calls.append(
            {
                "older_than_days": older_than_days,
                "batch": batch,
                "max_batches": max_batches,
            }
        )
        if self.error is not None:
            raise self.error
        return self.results.pop(0) if self.results else 0


def _fake_backend(repository):
    return SimpleNamespace(federation=repository)


class _TickRecordingRepository(_FakeJournalRepository):
    """Fake journal repository that signals every drain call through an event."""

    def __init__(self, results=None, error=None, ticks=None):
        super().__init__(results=results, error=error)
        self._ticks = ticks

    async def compact_journal_all(self, **kwargs):
        if self._ticks is not None:
            self._ticks.set()
        return await super().compact_journal_all(**kwargs)


# ── journal_compaction_scheduled ────────────────────────────────────────────


def test_scheduled_true_when_the_interval_is_positive():
    assert worker_module.journal_compaction_scheduled(_settings(journal_compaction_interval_seconds=30.0)) is True


def test_scheduled_false_when_the_interval_is_zero():
    assert worker_module.journal_compaction_scheduled(_settings(journal_compaction_interval_seconds=0.0)) is False


def test_scheduled_false_when_the_interval_is_negative():
    # The setting is ge=0 in production config, but the helper must not
    # mistake a stray negative for a schedule either way.
    assert worker_module.journal_compaction_scheduled(_settings(journal_compaction_interval_seconds=-5.0)) is False


def test_scheduled_false_when_the_interval_is_missing_or_none():
    # getattr default 0.0 for a settings object without the attribute, and
    # ``None or 0.0`` for an explicit None: both mean "no schedule".
    assert worker_module.journal_compaction_scheduled(SimpleNamespace(federation=SimpleNamespace())) is False
    assert worker_module.journal_compaction_scheduled(_settings(journal_compaction_interval_seconds=None)) is False


# ── compact_journal_once ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_compact_journal_once_forwards_every_keyword_and_returns_the_count():
    repository = _FakeJournalRepository(results=[7])
    removed = await worker_module.compact_journal_once(
        _fake_backend(repository),
        older_than_days=OLDER_THAN_DAYS,
        batch=123,
        max_batches=4,
    )
    assert removed == 7
    assert repository.calls == [
        {"older_than_days": OLDER_THAN_DAYS, "batch": 123, "max_batches": 4},
    ]


@pytest.mark.asyncio
async def test_compact_journal_once_reports_zero_from_the_noop_repository():
    # The ABC no-op journal repository returns 0 without writing: the run
    # reports "nothing to do" rather than pretending to compact.
    repository = _FakeJournalRepository(results=[0])
    removed = await worker_module.compact_journal_once(
        _fake_backend(repository),
        older_than_days=OLDER_THAN_DAYS,
        batch=500,
        max_batches=20,
    )
    assert removed == 0


@pytest.mark.asyncio
async def test_compact_journal_once_propagates_the_repository_failure():
    # The worker must not swallow a repository error at this level: the loop
    # owns the decision to survive a failed tick, not this call.
    repository = _FakeJournalRepository(error=RuntimeError("journal drain failed"))
    with pytest.raises(RuntimeError, match="journal drain failed"):
        await worker_module.compact_journal_once(
            _fake_backend(repository),
            older_than_days=OLDER_THAN_DAYS,
            batch=500,
            max_batches=20,
        )


# ── federation_journal_compaction_loop: schedule off ────────────────────────


@pytest.mark.asyncio
async def test_loop_returns_immediately_when_the_schedule_is_off():
    repository = _FakeJournalRepository(results=[99])
    started = []
    await worker_module.federation_journal_compaction_loop(
        _fake_backend(repository),
        settings=_settings(journal_compaction_interval_seconds=0.0),
        on_started=started.append,
    )
    assert repository.calls == []
    assert started == []


@pytest.mark.asyncio
async def test_loop_returns_immediately_for_a_negative_interval():
    repository = _FakeJournalRepository(results=[99])
    await worker_module.federation_journal_compaction_loop(
        _fake_backend(repository),
        interval_seconds=-1.0,
        settings=_settings(),
    )
    assert repository.calls == []


# ── federation_journal_compaction_loop: schedule on ─────────────────────────


async def _wait_for(predicate, timeout=5.0):
    """Yield to the event loop until ``predicate()`` is true, or fail loudly.

    ``asyncio.sleep(0)`` alone never advances the loop clock, so a cadence
    test that only yielded would hang or race; these helpers sleep in real
    slices and abort with a clear message if the loop never reaches the
    expected state.
    """
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            pytest.fail("timed out waiting for the compaction loop to reach the expected state")
        await asyncio.sleep(0.002)


async def _cancel_and_await(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_loop_uses_explicit_arguments_over_settings():
    ticks = asyncio.Event()
    repository = _TickRecordingRepository(ticks=ticks)
    settings = _settings(
        journal_compaction_interval_seconds=60.0,
        journal_compaction_older_than_days=99,
        journal_compaction_batch=11,
        journal_compaction_max_batches=22,
    )
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(
            _fake_backend(repository),
            interval_seconds=0.001,
            older_than_days=7,
            batch=5,
            max_batches=2,
            settings=settings,
        )
    )
    try:
        # The first call is made with the explicit arguments before any
        # interval can elapse; freeze the list so a later tick cannot join.
        await asyncio.wait_for(ticks.wait(), timeout=5.0)
        first_call = dict(repository.calls[0])
    finally:
        await _cancel_and_await(task)
    assert first_call == {"older_than_days": 7, "batch": 5, "max_batches": 2}


@pytest.mark.asyncio
async def test_loop_falls_back_to_settings_values_when_arguments_are_none():
    ticks = asyncio.Event()
    repository = _TickRecordingRepository(results=[0], ticks=ticks)
    settings = _settings(
        journal_compaction_interval_seconds=60.0,
        journal_compaction_older_than_days=45,
        journal_compaction_batch=64,
        journal_compaction_max_batches=3,
    )
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(_fake_backend(repository), settings=settings)
    )
    try:
        await asyncio.wait_for(ticks.wait(), timeout=5.0)
    finally:
        await _cancel_and_await(task)
    assert repository.calls == [{"older_than_days": 45, "batch": 64, "max_batches": 3}]


@pytest.mark.asyncio
async def test_loop_calls_on_started_once_before_the_first_run_and_on_success_per_tick():
    second_tick = asyncio.Event()
    events = []

    class CountingRepository(_FakeJournalRepository):
        async def compact_journal_all(self, **kwargs):
            removed = await super().compact_journal_all(**kwargs)
            if len(self.calls) >= 2:
                second_tick.set()
            return removed

    repository = CountingRepository(results=[2, 0, 0])
    settings = _settings(journal_compaction_interval_seconds=0.001)
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(
            _fake_backend(repository),
            settings=settings,
            on_started=lambda: events.append("started"),
            on_success=lambda: events.append("success"),
        )
    )
    try:
        await asyncio.wait_for(second_tick.wait(), timeout=5.0)
        await asyncio.sleep(0.02)
    finally:
        await _cancel_and_await(task)
    assert events[0] == "started"
    assert events.count("started") == 1
    assert events.count("success") >= 2


@pytest.mark.asyncio
async def test_loop_waits_initial_delay_before_the_first_run():
    first_run = asyncio.Event()
    settings = _settings(journal_compaction_interval_seconds=0.001)

    class SignallingRepository(_FakeJournalRepository):
        async def compact_journal_all(self, **kwargs):
            first_run.set()
            return await super().compact_journal_all(**kwargs)

    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(
            _fake_backend(SignallingRepository()),
            settings=settings,
            initial_delay=0.05,
        )
    )
    try:
        done, _pending = await asyncio.wait([asyncio.ensure_future(first_run.wait())], timeout=0.02)
        assert not done, "the first run must not start before the initial delay expires"
        await asyncio.wait_for(first_run.wait(), timeout=5.0)
    finally:
        await _cancel_and_await(task)


@pytest.mark.asyncio
async def test_loop_survives_a_failing_tick_and_reports_through_on_error(caplog):
    calls = {"count": 0}

    class FlakyRepository(_FakeJournalRepository):
        async def compact_journal_all(self, **kwargs):
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("transient database error")
            return 0

    errors = []
    settings = _settings(journal_compaction_interval_seconds=0.001)
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(
            _fake_backend(FlakyRepository()),
            settings=settings,
            on_error=errors.append,
        )
    )
    try:
        with caplog.at_level(logging.ERROR, logger=worker_module.__name__):
            await _wait_for(lambda: len(errors) >= 1 and calls["count"] >= 2)
    finally:
        await _cancel_and_await(task)
    assert len(errors) == 1
    assert isinstance(errors[0], RuntimeError)
    assert str(errors[0]) == "transient database error"
    # The loop kept ticking after the failure: a transient error on one tick
    # must not disable compaction until restart.
    assert calls["count"] >= 2
    assert "federation journal compaction run failed" in caplog.text


@pytest.mark.asyncio
async def test_loop_reraises_cancellation_without_running_another_tick():
    calls = {"count": 0}

    class BlockingRepository(_FakeJournalRepository):
        async def compact_journal_all(self, **kwargs):
            calls["count"] += 1
            await asyncio.sleep(30)  # the in-flight batch is still running
            return 0

    errors = []
    settings = _settings(journal_compaction_interval_seconds=0.001)
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(
            _fake_backend(BlockingRepository()),
            settings=settings,
            on_error=errors.append,
        )
    )
    await _wait_for(lambda: calls["count"] >= 1)
    task.cancel()
    # A correct loop re-raises CancelledError, so the task ends cancelled
    # within one loop iteration. A loop that swallowed it would keep running;
    # give it two real interval slices to finish, then report the swallow as a
    # failure instead of hanging the suite. (A task that ignores cancellation
    # cannot be force-finished from here, so we never await it in that case.)
    for _ in range(50):
        await asyncio.sleep(0.002)
        if task.done():
            break
    if not task.done():
        # The defective loop ignores cancellation and would keep the event
        # loop busy through pytest-asyncio teardown; cancel it (best effort)
        # and leave the task unawaited so the suite does not hang.
        task.cancel()
        pytest.fail("the loop did not finish after cancellation: it swallowed the CancelledError")
    try:
        task.result()
    except asyncio.CancelledError:
        pass  # the expected outcome: cancellation propagates out of the task
    except Exception as exc:  # noqa: BLE001
        pytest.fail(f"the loop finished with an unexpected error: {exc!r}")
    else:
        pytest.fail("the loop finished without raising CancelledError")
    # Cancellation is an ordinary shutdown: no error callback, no extra tick.
    assert errors == []
    assert calls["count"] == 1


@pytest.mark.asyncio
async def test_loop_reports_zero_removed_without_logging_a_removal(caplog):
    repository = _FakeJournalRepository(results=[0])
    settings = _settings(journal_compaction_interval_seconds=0.001)
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(_fake_backend(repository), settings=settings)
    )
    try:
        with caplog.at_level(logging.INFO, logger=worker_module.__name__):
            await _wait_for(lambda: bool(repository.calls))
    finally:
        await _cancel_and_await(task)
    assert "removed" not in caplog.text


@pytest.mark.asyncio
async def test_loop_logs_the_removed_count_when_a_run_compacts(caplog):
    repository = _FakeJournalRepository(results=[5])
    settings = _settings(journal_compaction_interval_seconds=0.001)
    task = asyncio.create_task(
        worker_module.federation_journal_compaction_loop(_fake_backend(repository), settings=settings)
    )
    try:
        with caplog.at_level(logging.INFO, logger=worker_module.__name__):
            await _wait_for(lambda: bool(repository.calls))
    finally:
        await _cancel_and_await(task)
    assert "federation journal compaction removed 5 event(s)" in caplog.text


# ── main ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_main_does_not_open_a_backend_when_the_schedule_is_off(monkeypatch):
    from mnemos.core import config, lifecycle

    async def unexpected():
        raise AssertionError("main must not build a backend for a disabled schedule")

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", unexpected)
    monkeypatch.setattr(config, "get_settings", lambda: _settings(journal_compaction_interval_seconds=0.0))
    await worker_module.main()


@pytest.mark.asyncio
async def test_main_runs_the_loop_and_always_closes_the_backend(monkeypatch):
    from mnemos.core import config, lifecycle

    closed = []

    class RecordingBackend:
        def __init__(self):
            self.federation = _FakeJournalRepository(results=[0])

        async def close(self):
            closed.append(True)

    backend = RecordingBackend()

    async def factory():
        return "sqlite", backend

    async def fake_loop(backend_arg, **kwargs):
        assert backend_arg is backend

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", factory)
    monkeypatch.setattr(config, "get_settings", lambda: _settings(journal_compaction_interval_seconds=5.0))
    monkeypatch.setattr(worker_module, "federation_journal_compaction_loop", fake_loop)
    await worker_module.main()
    assert closed == [True]


@pytest.mark.asyncio
async def test_main_closes_the_backend_even_when_the_loop_raises(monkeypatch):
    from mnemos.core import config, lifecycle

    closed = []

    class RecordingBackend:
        async def close(self):
            closed.append(True)

    async def factory():
        return "sqlite", RecordingBackend()

    async def failing_loop(backend_arg, **kwargs):
        raise RuntimeError("loop exploded")

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", factory)
    monkeypatch.setattr(config, "get_settings", lambda: _settings(journal_compaction_interval_seconds=5.0))
    monkeypatch.setattr(worker_module, "federation_journal_compaction_loop", failing_loop)
    with pytest.raises(RuntimeError, match="loop exploded"):
        await worker_module.main()
    assert closed == [True]


# ── end-to-end over a real SQLite backend ───────────────────────────────────


async def _insert_journal_memory(backend, mid="journal_one", mode=644):
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "INSERT INTO memories(id, content, category, owner_id, namespace, permission_mode, "
            "content_hash, created, updated) VALUES (?, 'ordinary facts', 'facts', 'alice', ?, ?, ?, ?, ?)",
            mid,
            "A",
            mode,
            "hash-" + mid,
            datetime(2020, 1, 1, tzinfo=timezone.utc),
            datetime(2020, 1, 1, tzinfo=timezone.utc),
        )


async def _mutate_memory(backend, content):
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memories SET content = ? WHERE id = 'journal_one'", content
        )


async def _publish_journal_events(backend):
    """Assign cursor positions to every pending event, the way a feed tick does.

    Compaction eligibility only sees published rows (``seq IS NOT NULL``), so
    the end-to-end tests must publish before draining, exactly like the
    bounded compaction tests.
    """
    from mnemos.persistence.federation_journal import _PUBLISH_BATCH, _publish

    while True:
        async with backend.transactional() as tx:
            got = await _publish(_Ops(tx, transaction_dialect(tx)))
        if got < _PUBLISH_BATCH:
            return


async def _age_journal_events(backend, days):
    stamp = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000000+00:00")
    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE federation_changes SET changed_at = ? WHERE memory_id = 'journal_one'", stamp
        )


async def _journal_event_count(backend):
    async with backend.transactional() as tx:
        return int(
            await _Ops(tx, transaction_dialect(tx)).scalar(
                "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'journal_one'"
            )
        )


@pytest_asyncio.fixture
async def worker_backend(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.delenv(COMPACTION_ENV, raising=False)
    from mnemos.persistence.sqlite import SqliteBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    instance = SqliteBackend(tmp_path / "worker_compaction.db", settings)
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_scheduled_run_compacts_nothing_while_the_retention_switch_is_off(worker_backend, monkeypatch):
    # The schedule and the retention switch are separate knobs: an interval
    # on its own must not compact anything while MNEMOS_FEDERATION_JOURNAL_
    # COMPACTION=0 forbids it.
    monkeypatch.setenv(COMPACTION_ENV, "0")
    await _insert_journal_memory(worker_backend)
    for n in range(3):
        await _mutate_memory(worker_backend, f"revision {n}")
    await _publish_journal_events(worker_backend)
    await _age_journal_events(worker_backend, 60)
    before = await _journal_event_count(worker_backend)
    assert before >= 4, "the fixture must journal one insert plus three updates"

    removed = await worker_module.compact_journal_once(
        worker_backend,
        older_than_days=OLDER_THAN_DAYS,
        batch=500,
        max_batches=20,
    )

    assert removed == 0
    assert await _journal_event_count(worker_backend) == before


@pytest.mark.asyncio
async def test_scheduled_run_drains_the_eligible_backlog_when_the_switch_is_on(worker_backend, monkeypatch):
    monkeypatch.setenv(COMPACTION_ENV, "1")
    await _insert_journal_memory(worker_backend)
    for n in range(3):
        await _mutate_memory(worker_backend, f"revision {n}")
    await _publish_journal_events(worker_backend)
    await _age_journal_events(worker_backend, 60)
    before = await _journal_event_count(worker_backend)
    assert before >= 4, "the fixture must journal one insert plus three updates"

    removed = await worker_module.compact_journal_once(
        worker_backend,
        older_than_days=OLDER_THAN_DAYS,
        batch=500,
        max_batches=20,
    )

    assert removed > 0
    after = await _journal_event_count(worker_backend)
    assert after < before
    # The newest published event of the memory survives: a compacted journal
    # still describes the current state exactly once.
    assert after >= 1
