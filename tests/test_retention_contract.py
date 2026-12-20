"""Retention contract and the SQLite implementation against the real schema.

These tests open a real SQLite database through ``SqliteBackend.open()`` (so
every migration in ``mnemos/db_migrations/migrations_sqlite`` runs) and insert
rows through plain SQL, leaning on the columns' own defaults wherever the
default is the thing under test. The implementation is only correct if it
agrees with what those migrations actually created:

* ``nats_dispatch_log`` is keyed by ``(event_id, subject)`` with a single
  ``dispatched_at`` time column and no ``id``.
* ``federation_sync_log`` timestamps default to ``CURRENT_TIMESTAMP``, which
  SQLite renders as ``'YYYY-MM-DD HH:MM:SS'`` (space separator, UTC).
* ``webhook_deliveries`` ages on ``status_updated_at``, and only the
  dispatcher's terminal statuses are ever eligible.

A separate test executes the retention statements with a probe so a column
that does not exist fails loudly instead of silently matching nothing.
"""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.persistence import sqlite_retention as sqlite_retention_module
from mnemos.persistence.retention import (
    REPLAY_HORIZON_SECONDS,
    RetentionPolicy,
    RetentionRepository,
)
from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.sqlite_retention import SqliteRetentionRepository
from mnemos.webhooks.types import TERMINAL_DELIVERY_STATUSES

NOW = datetime(2026, 1, 1, 12, 0, 0)
DAY = 60 * 60 * 24


# ----------------------------------------------------------------- primitives


def _run(tmp_path: Path, body):
    """Open a real SQLite backend on a file and run ``body(backend)``."""

    async def _driver():
        backend = SqliteBackend(tmp_path / "retention.db", SimpleNamespace())
        await backend.open()
        try:
            return await body(backend)
        finally:
            await backend.close()

    return asyncio.run(_driver())


def _fmt(dt: datetime) -> str:
    """The exact text shape SQLite's CURRENT_TIMESTAMP writes."""
    return dt.strftime("%Y-%m-%d %H:%M:%S")


async def _execute(backend: SqliteBackend, sql: str, params: tuple = ()) -> int:
    async with backend.transactional() as tx:
        cursor = await tx.conn.execute(sql, params)
        try:
            return int(cursor.rowcount or 0)
        finally:
            await cursor.close()


async def _fetchall(backend: SqliteBackend, sql: str, params: tuple = ()) -> list[tuple]:
    async with backend.transactional() as tx:
        cursor = await tx.conn.execute(sql, params)
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
    out = []
    for row in rows:
        if isinstance(row, dict):
            out.append(tuple(row.values()))
        else:
            out.append(tuple(row))
    return out


async def _fetchscalar(backend: SqliteBackend, sql: str, params: tuple = ()):
    rows = await _fetchall(backend, sql, params)
    if not rows:
        return None
    return rows[0][0]


async def _seed_peer(backend: SqliteBackend, peer_id: str = "peer1") -> None:
    await _execute(
        backend,
        "INSERT OR IGNORE INTO federation_peers (id, base_url, name) VALUES (?, ?, ?)",
        (peer_id, "https://peer.example", peer_id),
    )


async def _seed_subscription(backend: SqliteBackend, sub_id: str = "sub1") -> None:
    await _execute(
        backend,
        "INSERT OR IGNORE INTO webhook_subscriptions (id, url, events) VALUES (?, ?, ?)",
        (sub_id, "https://hooks.example/x", '["memory.created"]'),
    )


async def _insert_sync_log(
    backend: SqliteBackend,
    row_id: str,
    *,
    started_at: str | None = None,
    peer_id: str = "peer1",
) -> None:
    # Omitting started_at exercises the column's real CURRENT_TIMESTAMP default.
    if started_at is None:
        await _execute(
            backend,
            "INSERT INTO federation_sync_log (id, peer_id) VALUES (?, ?)",
            (row_id, peer_id),
        )
    else:
        await _execute(
            backend,
            "INSERT INTO federation_sync_log (id, peer_id, started_at) VALUES (?, ?, ?)",
            (row_id, peer_id, started_at),
        )


async def _insert_dispatch_log(
    backend: SqliteBackend,
    event_id: str,
    subject: str,
    *,
    dispatched_at: str | None = None,
) -> None:
    if dispatched_at is None:
        await _execute(
            backend,
            "INSERT INTO nats_dispatch_log (event_id, subject) VALUES (?, ?)",
            (event_id, subject),
        )
    else:
        await _execute(
            backend,
            "INSERT INTO nats_dispatch_log (event_id, subject, dispatched_at) VALUES (?, ?, ?)",
            (event_id, subject, dispatched_at),
        )


async def _insert_delivery(
    backend: SqliteBackend,
    row_id: str,
    *,
    status: str,
    status_updated_at: str | None = None,
    lease_expires_at: str | None = None,
    superseded: int = 1,
    attempt_num: int = 1,
    payload_hash: str | None = None,
    sub_id: str = "sub1",
) -> None:
    # status_updated_at omitted -> real CURRENT_TIMESTAMP default, i.e. "now".
    await _execute(
        backend,
        "INSERT INTO webhook_deliveries "
        "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
        " status, status_updated_at, lease_expires_at, superseded) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, "
        "        COALESCE(?, CURRENT_TIMESTAMP), ?, ?)",
        (
            row_id,
            sub_id,
            "memory.created",
            "{}",
            payload_hash or f"hash-{row_id}",
            attempt_num,
            status,
            status_updated_at,
            lease_expires_at,
            superseded,
        ),
    )


def _repo(backend: SqliteBackend) -> SqliteRetentionRepository:
    return SqliteRetentionRepository(backend)


# -------------------------------------------------------------------- contract


def test_all_four_tables_are_on_the_contract():
    assert set(RetentionRepository.__abstractmethods__) == {
        "retain_federation_sync_log",
        "retain_webhook_deliveries",
        "retain_nats_dispatch_log",
        "retain_mcp_oauth_tokens",
        "retain_agent_identity_nonces",
    }


def test_sqlite_backend_exposes_retention_repository(tmp_path: Path):
    async def body(backend):
        assert isinstance(backend._retention, SqliteRetentionRepository)
        return True

    assert _run(tmp_path, body) is True


def test_retention_policy_validation():
    with pytest.raises(ValueError):
        RetentionPolicy(max_age_seconds=-1, batch_size=10)
    with pytest.raises(ValueError):
        RetentionPolicy(max_age_seconds=10, batch_size=0)


def test_retention_policy_valid():
    policy = RetentionPolicy(max_age_seconds=60, batch_size=10)
    assert policy.max_age_seconds == 60
    assert policy.batch_size == 10


def test_replay_horizon_is_a_positive_window():
    assert REPLAY_HORIZON_SECONDS > 0


# --------------------------------------------------------- federation_sync_log


def test_federation_deletes_only_rows_older_than_cutoff(tmp_path: Path):
    async def body(backend):
        await _seed_peer(backend)
        # Cutoff is exactly 8 days before NOW.
        await _insert_sync_log(backend, "exact", started_at=_fmt(NOW - timedelta(days=8)))
        await _insert_sync_log(backend, "older", started_at=_fmt(NOW - timedelta(days=8, seconds=1)))
        result = await _repo(backend).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=8 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 1
        assert result.table == "federation_sync_log"
        ids = {row[0] for row in await _fetchall(backend, "SELECT id FROM federation_sync_log")}
        assert ids == {"exact"}, "row exactly at the cutoff must survive"
        return True

    assert _run(tmp_path, body) is True


def test_federation_same_day_space_vs_t_separator(tmp_path: Path):
    """A cutoff rendered with 'T' would mis-order rows within the same day."""

    async def body(backend):
        await _seed_peer(backend)
        # The replay/dedup horizon is far longer than this policy window, so the
        # effective floor is the horizon, not the policy cutoff.
        floor = NOW - timedelta(seconds=REPLAY_HORIZON_SECONDS)
        await _insert_sync_log(backend, "just-older", started_at=_fmt(floor - timedelta(seconds=1)))
        await _insert_sync_log(backend, "at-floor", started_at=_fmt(floor))
        result = await _repo(backend).retain_federation_sync_log(RetentionPolicy(max_age_seconds=1, batch_size=10), NOW)
        assert result.deleted == 1
        ids = {row[0] for row in await _fetchall(backend, "SELECT id FROM federation_sync_log")}
        assert ids == {"at-floor"}
        return True

    assert _run(tmp_path, body) is True


def test_federation_rows_from_real_column_default_survive(tmp_path: Path):
    async def body(backend):
        await _seed_peer(backend)
        # Written by the column's own CURRENT_TIMESTAMP default, so the value
        # is wall-clock now -- not the frozen NOW the other tests seed with.
        await _insert_sync_log(backend, "defaulted")
        stored = await _fetchscalar(backend, "SELECT started_at FROM federation_sync_log WHERE id = 'defaulted'")
        # The default is space-separated, second-resolution UTC with no zone.
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", stored)
        parsed = datetime.strptime(stored, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        # The comparison clock must sit at or after the stored value, or a row
        # written moments ago would look older than a one-day window and the
        # assertion below would pass for the wrong reason. Deriving it from the
        # stored value keeps the test deterministic regardless of when it runs.
        now = max(parsed + timedelta(seconds=1), datetime.now(timezone.utc))
        result = await _repo(backend).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=DAY, batch_size=10), now
        )
        assert result.deleted == 0
        assert result.more is False
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM federation_sync_log") == 1
        return True

    assert _run(tmp_path, body) is True


def test_federation_respects_replay_horizon_floor(tmp_path: Path):
    async def body(backend):
        await _seed_peer(backend)
        # Older than the 1-day policy but inside the replay horizon.
        await _insert_sync_log(backend, "inside", started_at=_fmt(NOW - timedelta(days=2)))
        result = await _repo(backend).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=DAY, batch_size=10), NOW
        )
        assert result.deleted == 0
        assert result.more is False
        return True

    assert _run(tmp_path, body) is True


def test_federation_batch_bound_then_resume_to_completion(tmp_path: Path):
    async def body(backend):
        await _seed_peer(backend)
        for i in range(5):
            await _insert_sync_log(backend, f"r{i}", started_at=_fmt(NOW - timedelta(days=40, seconds=i)))
        repo = _repo(backend)
        policy = RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2)

        first = await repo.retain_federation_sync_log(policy, NOW)
        assert first.deleted == 2
        assert first.remaining_candidates == 3
        assert first.more is True

        second = await repo.retain_federation_sync_log(policy, NOW)
        assert second.deleted == 2
        assert second.more is True

        third = await repo.retain_federation_sync_log(policy, NOW)
        assert third.deleted == 1
        assert third.remaining_candidates == 0
        assert third.more is False

        remaining = await _fetchscalar(backend, "SELECT COUNT(*) FROM federation_sync_log")
        assert remaining == 0
        return True

    assert _run(tmp_path, body) is True


def test_federation_remaining_candidates_measures_rows_still_matching(tmp_path: Path):
    """remaining_candidates is re-counted after the delete, not subtracted.

    A batch larger than the candidate set must report zero remaining, and a
    partial batch must report exactly the survivors -- with a mix of eligible
    and ineligible rows so a count that ignored the predicate would show up.
    """

    async def body(backend):
        await _seed_peer(backend)
        for i in range(3):
            await _insert_sync_log(backend, f"old{i}", started_at=_fmt(NOW - timedelta(days=40, seconds=i)))
        # Ineligible: inside the policy window and inside the replay floor.
        await _insert_sync_log(backend, "recent", started_at=_fmt(NOW - timedelta(days=1)))

        repo = _repo(backend)

        # Batch larger than the candidate set: everything goes, nothing remains.
        whole = await repo.retain_federation_sync_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=100), NOW)
        assert (whole.deleted, whole.remaining_candidates, whole.more) == (3, 0, False)
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM federation_sync_log") == 1

        # Re-seed, then take a partial batch: the count is the true remainder.
        for i in range(3):
            await _insert_sync_log(backend, f"old-b{i}", started_at=_fmt(NOW - timedelta(days=40, seconds=i)))
        partial = await repo.retain_federation_sync_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2), NOW)
        assert (partial.deleted, partial.remaining_candidates, partial.more) == (2, 1, True)
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM federation_sync_log") == 2
        return True

    assert _run(tmp_path, body) is True


def test_scalar_reads_count_from_both_row_shapes():
    # The backend installs a dict row factory; a caller may pass a tuple row.
    assert sqlite_retention_module._scalar(None) == 0
    assert sqlite_retention_module._scalar({"COUNT(*)": 7}) == 7
    assert sqlite_retention_module._scalar((4,)) == 4


def test_federation_empties_cleanly(tmp_path: Path):
    async def body(backend):
        result = await _repo(backend).retain_federation_sync_log(
            RetentionPolicy(max_age_seconds=60, batch_size=10), NOW
        )
        assert (result.deleted, result.remaining_candidates, result.more) == (0, 0, False)
        return True

    assert _run(tmp_path, body) is True


# ----------------------------------------------------------- nats_dispatch_log


def test_nats_deletes_by_composite_key(tmp_path: Path):
    """Deleting one (event_id, subject) row leaves the same event_id's other rows.

    e2 appears under two subjects: s2 is past the cutoff and goes, s3 is
    recent and stays. Deleting by event_id alone would take both.
    """

    async def body(backend):
        await _insert_dispatch_log(backend, "e1", "s1", dispatched_at=_fmt(NOW - timedelta(days=40)))
        await _insert_dispatch_log(backend, "e2", "s2", dispatched_at=_fmt(NOW - timedelta(days=40)))
        # Recent relative to the 30-day window, so it is not a candidate.
        await _insert_dispatch_log(backend, "e2", "s3", dispatched_at=_fmt(NOW - timedelta(seconds=5)))
        result = await _repo(backend).retain_nats_dispatch_log(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 2
        assert result.more is False
        rows = sorted(await _fetchall(backend, "SELECT event_id, subject FROM nats_dispatch_log"))
        assert rows == [("e2", "s3")]
        return True

    assert _run(tmp_path, body) is True


def test_nats_exact_cutoff_kept_one_second_older_deleted(tmp_path: Path):
    async def body(backend):
        cutoff = NOW - timedelta(days=8)
        await _insert_dispatch_log(backend, "at-cutoff", "s", dispatched_at=_fmt(cutoff))
        await _insert_dispatch_log(backend, "one-older", "s", dispatched_at=_fmt(cutoff - timedelta(seconds=1)))
        result = await _repo(backend).retain_nats_dispatch_log(
            RetentionPolicy(max_age_seconds=8 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 1
        rows = await _fetchall(backend, "SELECT event_id FROM nats_dispatch_log")
        assert rows == [("at-cutoff",)]
        return True

    assert _run(tmp_path, body) is True


def test_nats_uses_real_dispatched_at_default(tmp_path: Path):
    async def body(backend):
        await _insert_dispatch_log(backend, "fresh", "s")  # datetime('now') default
        stored = await _fetchscalar(backend, "SELECT dispatched_at FROM nats_dispatch_log WHERE event_id = 'fresh'")
        # datetime('now') renders space-separated, second-resolution UTC.
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", stored)
        # Anchor the clock to the stored value, as above, so a row written a
        # moment ago cannot be classified as old by test timing.
        parsed = datetime.strptime(stored, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        now = max(parsed + timedelta(seconds=1), datetime.now(timezone.utc))
        result = await _repo(backend).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=DAY, batch_size=10), now)
        assert result.deleted == 0
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM nats_dispatch_log") == 1
        return True

    assert _run(tmp_path, body) is True


def test_nats_respects_replay_horizon_floor(tmp_path: Path):
    """The floor is REPLAY_HORIZON_SECONDS, not the (shorter) policy window.

    A row inside the horizon survives even though the policy would delete it;
    a row outside the horizon is deleted. The boundary is derived from the
    contract constant, so this test cannot drift from the implementation.
    """
    floor = NOW - timedelta(seconds=REPLAY_HORIZON_SECONDS)

    async def body(backend):
        # Inside the horizon: a 1-day policy would delete it, the floor saves it.
        await _insert_dispatch_log(backend, "inside", "s-inside", dispatched_at=_fmt(floor + timedelta(seconds=1)))
        # Exactly at the floor: the predicate is exclusive, so it survives.
        await _insert_dispatch_log(backend, "at-floor", "s-floor", dispatched_at=_fmt(floor))
        # Outside the horizon: eligible.
        await _insert_dispatch_log(backend, "outside", "s-outside", dispatched_at=_fmt(floor - timedelta(seconds=1)))
        assert REPLAY_HORIZON_SECONDS > DAY, "floor must be longer than the policy used here"

        result = await _repo(backend).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=DAY, batch_size=10), NOW)
        assert result.deleted == 1
        assert result.more is False
        rows = sorted(r[0] for r in await _fetchall(backend, "SELECT event_id FROM nats_dispatch_log"))
        assert rows == ["at-floor", "inside"]
        return True

    assert _run(tmp_path, body) is True


def test_nats_batch_bound_then_resume_to_completion(tmp_path: Path):
    async def body(backend):
        for i in range(5):
            await _insert_dispatch_log(backend, f"e{i}", "s", dispatched_at=_fmt(NOW - timedelta(days=40, seconds=i)))
        repo = _repo(backend)
        policy = RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2)

        # Every step is asserted explicitly; the loop is bounded by the row
        # count, so a bug that keeps reporting more=True fails the test
        # instead of hanging it.
        results = [await repo.retain_nats_dispatch_log(policy, NOW)]
        for _ in range(5):
            if not results[-1].more:
                break
            results.append(await repo.retain_nats_dispatch_log(policy, NOW))

        assert [(r.deleted, r.remaining_candidates, r.more) for r in results] == [
            (2, 3, True),
            (2, 1, True),
            (1, 0, False),
        ]
        # A further call on an empty table reports nothing to do.
        empty = await repo.retain_nats_dispatch_log(policy, NOW)
        assert (empty.deleted, empty.remaining_candidates, empty.more) == (0, 0, False)
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM nats_dispatch_log") == 0
        return True

    assert _run(tmp_path, body) is True


def test_nats_empties_cleanly(tmp_path: Path):
    async def body(backend):
        result = await _repo(backend).retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=60, batch_size=10), NOW)
        assert (result.deleted, result.remaining_candidates, result.more) == (0, 0, False)
        return True

    assert _run(tmp_path, body) is True


# ---------------------------------------------------------- webhook_deliveries


def test_webhook_terminal_statuses_come_from_the_dispatcher():
    # The dispatcher's terminal set, not a guess: attempts still in flight are
    # 'pending'/'retrying' and must never be treated as finished.
    assert TERMINAL_DELIVERY_STATUSES == frozenset({"succeeded", "abandoned"})
    assert "pending" not in TERMINAL_DELIVERY_STATUSES
    assert "retrying" not in TERMINAL_DELIVERY_STATUSES


def test_webhook_deletes_old_terminal_superseded_attempts(tmp_path: Path):
    async def body(backend):
        await _seed_subscription(backend)
        old = _fmt(NOW - timedelta(days=100))
        for i, status in enumerate(sorted(TERMINAL_DELIVERY_STATUSES)):
            await _insert_delivery(
                backend,
                f"done-{i}",
                status=status,
                status_updated_at=old,
                attempt_num=i + 1,
            )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == len(TERMINAL_DELIVERY_STATUSES)
        assert result.table == "webhook_deliveries"
        return True

    assert _run(tmp_path, body) is True


@pytest.mark.parametrize("status", ["pending", "retrying"])
def test_webhook_non_terminal_survives(tmp_path: Path, status: str):
    async def body(backend):
        await _seed_subscription(backend)
        await _insert_delivery(
            backend,
            f"{status}-row",
            status=status,
            status_updated_at=_fmt(NOW - timedelta(days=100)),
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 0
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM webhook_deliveries") == 1
        return True

    assert _run(tmp_path, body) is True


def test_webhook_live_lease_survives_even_when_terminal(tmp_path: Path):
    async def body(backend):
        await _seed_subscription(backend)
        await _insert_delivery(
            backend,
            "leased",
            status="succeeded",
            status_updated_at=_fmt(NOW - timedelta(days=100)),
            # Lease only expires after NOW, so it is still live at deletion time.
            lease_expires_at=_fmt(NOW + timedelta(hours=1)),
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 0
        # It does not match the predicate at all, so it is not a candidate.
        assert result.remaining_candidates == 0
        assert result.more is False
        # And the row is still there, still terminal and not superseded.
        rows = await _fetchall(backend, "SELECT id, status, superseded FROM webhook_deliveries")
        assert rows == [("leased", "succeeded", 1)]
        return True

    assert _run(tmp_path, body) is True


def test_webhook_lease_is_compared_to_now_not_the_cutoff(tmp_path: Path):
    """A lease that expired long after the cutoff is still live at NOW."""

    async def body(backend):
        await _seed_subscription(backend)
        # Terminal long before the cutoff, but its lease only runs out tomorrow.
        await _insert_delivery(
            backend,
            "lease-until-tomorrow",
            status="abandoned",
            status_updated_at=_fmt(NOW - timedelta(days=400)),
            lease_expires_at=_fmt(NOW + timedelta(days=1)),
        )
        # Control row: expired lease, eligible.
        await _insert_delivery(
            backend,
            "lease-expired",
            status="abandoned",
            status_updated_at=_fmt(NOW - timedelta(days=400)),
            lease_expires_at=_fmt(NOW - timedelta(days=399)),
            payload_hash="hash-control",
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 1
        rows = await _fetchall(backend, "SELECT id FROM webhook_deliveries")
        assert rows == [("lease-until-tomorrow",)]
        return True

    assert _run(tmp_path, body) is True


def test_webhook_not_superseded_pending_replay_survives(tmp_path: Path):
    """A terminal row is only deletable once it is also superseded.

    Both rows below are terminal and far older than the policy window, so age
    alone would delete both. Only the superseded one is deletable: superseded=0
    means the retry chain may still replay this attempt. The superseded row is
    the control that proves the age predicate really does fire -- without it
    this case would pass even if nothing were ever deleted.
    """

    async def body(backend):
        await _seed_subscription(backend)
        await _insert_delivery(
            backend,
            "replayable",
            status="succeeded",
            status_updated_at=_fmt(NOW - timedelta(days=100)),
            superseded=0,
        )
        await _insert_delivery(
            backend,
            "superseded-old",
            status="succeeded",
            status_updated_at=_fmt(NOW - timedelta(days=100)),
            superseded=1,
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 1
        assert result.more is False
        rows = await _fetchall(backend, "SELECT id FROM webhook_deliveries")
        assert rows == [("replayable",)]
        return True

    assert _run(tmp_path, body) is True


def test_webhook_terminal_superseded_old_row_is_deleted(tmp_path: Path):
    """The plain eligible case: terminal, superseded, no lease, past cutoff.

    Every other webhook case asserts that *something* survives; this one pins
    that a row meeting all four conditions does go, and reports itself as
    remaining until it does.
    """

    async def body(backend):
        await _seed_subscription(backend)
        await _insert_delivery(
            backend,
            "eligible",
            status="abandoned",
            status_updated_at=_fmt(NOW - timedelta(days=100)),
            superseded=1,
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert (result.deleted, result.remaining_candidates, result.more) == (1, 0, False)
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM webhook_deliveries") == 0
        return True

    assert _run(tmp_path, body) is True


def test_webhook_age_is_status_updated_not_created(tmp_path: Path):
    async def body(backend):
        await _seed_subscription(backend)
        # Created long ago (would be eligible on created_at) but only just
        # became terminal, so it must survive.
        await _execute(
            backend,
            "INSERT INTO webhook_deliveries "
            "(id, subscription_id, event_type, payload, payload_hash, status, "
            " created_at, status_updated_at, superseded) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
            (
                "recently-terminal",
                "sub1",
                "memory.created",
                "{}",
                "hash-recent",
                "succeeded",
                _fmt(NOW - timedelta(days=400)),
                _fmt(NOW - timedelta(seconds=1)),
            ),
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 0
        return True

    assert _run(tmp_path, body) is True


def test_webhook_exact_status_cutoff_kept(tmp_path: Path):
    async def body(backend):
        await _seed_subscription(backend)
        cutoff = NOW - timedelta(days=30)
        await _insert_delivery(backend, "at-cutoff", status="abandoned", status_updated_at=_fmt(cutoff))
        await _insert_delivery(
            backend,
            "one-older",
            status="abandoned",
            status_updated_at=_fmt(cutoff - timedelta(seconds=1)),
        )
        result = await _repo(backend).retain_webhook_deliveries(
            RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW
        )
        assert result.deleted == 1
        rows = await _fetchall(backend, "SELECT id FROM webhook_deliveries")
        assert rows == [("at-cutoff",)]
        return True

    assert _run(tmp_path, body) is True


def test_webhook_batch_bound_then_resume_to_completion(tmp_path: Path):
    async def body(backend):
        await _seed_subscription(backend)
        # All strictly older than the cutoff (the predicate is exclusive).
        base = NOW - timedelta(days=30, minutes=5)
        for i in range(5):
            await _insert_delivery(
                backend,
                f"d{i}",
                status="abandoned",
                status_updated_at=_fmt(base + timedelta(seconds=i)),
            )
        repo = _repo(backend)
        policy = RetentionPolicy(max_age_seconds=30 * DAY, batch_size=2)
        first = await repo.retain_webhook_deliveries(policy, NOW)
        assert (first.deleted, first.remaining_candidates, first.more) == (2, 3, True)
        while (await repo.retain_webhook_deliveries(policy, NOW)).more:
            pass
        await repo.retain_webhook_deliveries(policy, NOW)
        assert await _fetchscalar(backend, "SELECT COUNT(*) FROM webhook_deliveries") == 0
        return True

    assert _run(tmp_path, body) is True


def test_webhook_empties_cleanly(tmp_path: Path):
    async def body(backend):
        result = await _repo(backend).retain_webhook_deliveries(RetentionPolicy(max_age_seconds=60, batch_size=10), NOW)
        assert (result.deleted, result.remaining_candidates, result.more) == (0, 0, False)
        return True

    assert _run(tmp_path, body) is True


# ------------------------------------------------------------ mcp_oauth_tokens


def test_oauth_returns_empty_result_on_sqlite(tmp_path: Path):
    async def body(backend):
        result = await _repo(backend).retain_mcp_oauth_tokens(
            RetentionPolicy(max_age_seconds=90 * DAY, batch_size=10), NOW
        )
        assert result.table == "mcp_oauth_tokens"
        assert result.deleted == 0
        assert result.remaining_candidates == 0
        assert result.more is False
        # It must not reach for an unrelated OAuth table either.
        tables = {row[0] for row in await _fetchall(backend, "SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert "mcp_oauth_tokens" not in tables
        assert "oauth_mcp_tokens" in tables  # the store SQLite really has
        return True

    assert _run(tmp_path, body) is True


# ----------------------------------------------------------- schema guard test


class _RecordingConnection:
    """Connection proxy that records every statement handed to the driver."""

    def __init__(self, conn, sink: list[tuple[str, tuple]]) -> None:
        self._conn = conn
        self._sink = sink

    async def execute(self, sql, params=()):
        self._sink.append((" ".join(sql.split()), tuple(params)))
        return await self._conn.execute(sql, params)

    def __getattr__(self, name):  # pragma: no cover - passthrough
        return getattr(self._conn, name)


class _RecordingTransaction:
    def __init__(self, tx, sink: list[tuple[str, tuple]]) -> None:
        self._tx = tx
        self._conn = _RecordingConnection(tx.conn, sink)

    @property
    def conn(self):
        return self._conn


class _RecordingBackend:
    """Backend proxy whose transactions expose a recording connection."""

    def __init__(self, backend, sink: list[tuple[str, tuple]]) -> None:
        self._backend = backend
        self._sink = sink

    def transactional(self, **kwargs):
        inner = self._backend.transactional(**kwargs)
        sink = self._sink

        class _Scope:
            async def __aenter__(self_inner):
                tx = await inner.__aenter__()
                return _RecordingTransaction(tx, sink)

            async def __aexit__(self_inner, *exc):
                return await inner.__aexit__(*exc)

        return _Scope()


@pytest.mark.parametrize(
    "method_name",
    [
        "retain_federation_sync_log",
        "retain_webhook_deliveries",
        "retain_nats_dispatch_log",
    ],
)
def test_retention_sql_matches_real_schema(tmp_path: Path, method_name: str):
    """Every column the retention SQL names must exist in the migrated schema.

    The method is run against the real database through a recording proxy.
    Each recorded SELECT/DELETE is then re-prepared by the engine. SQLite
    resolves every identifier at prepare time, so an invented column raises
    ``OperationalError``. Running the method already had that effect; this
    assertion makes the guarantee explicit and fails loudly with the statement.
    """

    async def body(backend):
        sink: list[tuple[str, tuple]] = []
        repo = SqliteRetentionRepository(_RecordingBackend(backend, sink))
        policy = RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10)
        await getattr(repo, method_name)(policy, NOW)

        assert sink, f"{method_name} issued no SQL"
        # Re-prepare every recorded statement against the real tables. SQLite
        # resolves identifiers at prepare time, so a column that does not exist
        # raises instead of matching nothing.
        async with backend.transactional() as tx:
            for sql, params in sink:
                try:
                    cursor = await tx.conn.execute(sql, params)
                except Exception as exc:  # noqa: BLE001 - re-raised with context
                    raise AssertionError(f"{method_name} SQL does not match the real schema: {sql}") from exc
                else:
                    close = getattr(cursor, "close", None)
                    if close is not None:
                        await close()
        return sink

    sink = _run(tmp_path, body)

    # Guard against a silent re-introduction of the round-1 mistakes.
    joined = " \n ".join(sql for sql, _ in sink)
    if method_name == "retain_webhook_deliveries":
        # Ageing uses status_updated_at; created_at is a different clock.
        assert "status_updated_at" in joined
        assert "created_at" not in joined
    if method_name in {"retain_federation_sync_log", "retain_nats_dispatch_log"}:
        # Space-separated, second-resolution UTC cutoff, never isoformat().
        cutoff_params = [p for sql, ps in sink for p in ps if isinstance(p, str)]
        assert cutoff_params
        for value in cutoff_params:
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", value), value


def test_nats_sql_never_references_a_missing_id_column(tmp_path: Path):
    async def body(backend):
        sink: list[tuple[str, tuple]] = []
        repo = SqliteRetentionRepository(_RecordingBackend(backend, sink))
        await repo.retain_nats_dispatch_log(RetentionPolicy(max_age_seconds=30 * DAY, batch_size=10), NOW)
        return sink

    sink = _run(tmp_path, body)
    for sql, params in sink:
        # nats_dispatch_log has no `id`; only the composite key / rowid exist.
        assert not re.search(r"\bid\b", sql), sql
    # The delete must key on something the table actually has.
    deletes = [sql for sql, _ in sink if sql.startswith("DELETE")]
    assert deletes
    for sql in deletes:
        assert "rowid" in sql or "event_id" in sql, sql


@pytest.mark.asyncio
async def test_worker_sleeps_between_passes_when_no_stop_event(monkeypatch):
    """Without a stop event the worker must await its sleep, not spin."""
    import asyncio
    from types import SimpleNamespace

    from mnemos.persistence.retention import RetentionResult
    from mnemos.workers import retention as worker

    monkeypatch.setattr(worker, "retention_enabled", lambda: True)
    monkeypatch.setattr(worker, "retention_sleep_seconds", lambda: 7)

    class _Repo:
        passes = 0

        async def _result(self, table):
            return RetentionResult(table=table, deleted=0, remaining_candidates=0, more=False)

        async def retain_federation_sync_log(self, policy, now):
            type(self).passes += 1
            return await self._result("federation_sync_log")

        async def retain_webhook_deliveries(self, policy, now):
            return await self._result("webhook_deliveries")

        async def retain_nats_dispatch_log(self, policy, now):
            return await self._result("nats_dispatch_log")

        async def retain_mcp_oauth_tokens(self, policy, now):
            return await self._result("mcp_oauth_tokens")

        async def retain_agent_identity_nonces(self, policy, now):
            return await self._result("agent_identity_nonces")

    slept: list[float] = []

    async def _fake_sleep(seconds):
        slept.append(seconds)
        raise asyncio.CancelledError

    monkeypatch.setattr(worker.asyncio, "sleep", _fake_sleep)

    with pytest.raises(asyncio.CancelledError):
        await worker.retention_worker(SimpleNamespace(_retention=_Repo()))

    assert slept == [7]
    assert _Repo.passes == 1


class _NonceRecordingRepo:
    """Recording fake: every retention method is a no-op except the nonce sweep, which is logged."""

    def __init__(self, fail_sweep: bool = False) -> None:
        self.nonce_calls: list[tuple[object, object]] = []
        self._fail_sweep = fail_sweep

    async def _empty(self, table):
        from mnemos.persistence.retention import RetentionResult

        return RetentionResult(table=table, deleted=0, remaining_candidates=0, more=False)

    async def retain_federation_sync_log(self, policy, now):
        return await self._empty("federation_sync_log")

    async def retain_webhook_deliveries(self, policy, now):
        return await self._empty("webhook_deliveries")

    async def retain_nats_dispatch_log(self, policy, now):
        return await self._empty("nats_dispatch_log")

    async def retain_mcp_oauth_tokens(self, policy, now):
        return await self._empty("mcp_oauth_tokens")

    async def retain_agent_identity_nonces(self, policy, now):
        self.nonce_calls.append((policy, now))
        if self._fail_sweep:
            raise RuntimeError("sweep failed")
        return await self._empty("agent_identity_nonces")


async def _run_one_worker_pass(monkeypatch, repo) -> None:
    import asyncio
    from types import SimpleNamespace

    from mnemos.workers import retention as worker

    monkeypatch.setattr(worker, "retention_enabled", lambda: True)
    monkeypatch.setattr(worker, "retention_sleep_seconds", lambda: 5)

    async def _stop_after_first_sleep(seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(worker.asyncio, "sleep", _stop_after_first_sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker.retention_worker(SimpleNamespace(_retention=repo))


@pytest.mark.asyncio
async def test_worker_runs_the_agent_nonce_sweep_once_per_pass_with_a_bounded_policy(monkeypatch):
    """Each pass calls the nonce sweep exactly once, with the configured age and batch bound."""
    monkeypatch.setenv("MNEMOS_RETENTION_AGENT_NONCE_MAX_AGE_SECONDS", "321")
    monkeypatch.setenv("MNEMOS_RETENTION_AGENT_NONCE_BATCH_SIZE", "37")
    repo = _NonceRecordingRepo()

    await _run_one_worker_pass(monkeypatch, repo)

    assert len(repo.nonce_calls) == 1, "the retention worker did not call the nonce sweep"
    policy, now = repo.nonce_calls[0]
    assert (policy.max_age_seconds, policy.batch_size) == (321, 37)
    assert isinstance(now, datetime)


@pytest.mark.asyncio
async def test_worker_nonce_sweep_defaults_are_bounded(monkeypatch):
    """Without overrides the sweep runs with the documented bounded defaults."""
    monkeypatch.delenv("MNEMOS_RETENTION_AGENT_NONCE_MAX_AGE_SECONDS", raising=False)
    monkeypatch.delenv("MNEMOS_RETENTION_AGENT_NONCE_BATCH_SIZE", raising=False)
    repo = _NonceRecordingRepo()

    await _run_one_worker_pass(monkeypatch, repo)

    policy, _ = repo.nonce_calls[0]
    assert (policy.max_age_seconds, policy.batch_size) == (900, 1000)


@pytest.mark.asyncio
async def test_worker_survives_a_failing_nonce_sweep(monkeypatch):
    """A sweep error is logged and the worker still reaches its sleep (no crash loop)."""
    repo = _NonceRecordingRepo(fail_sweep=True)

    await _run_one_worker_pass(monkeypatch, repo)

    assert len(repo.nonce_calls) == 1


@pytest.mark.asyncio
async def test_worker_prunes_intake_hashes_with_configured_cutoff_and_limit(monkeypatch):
    from contextlib import asynccontextmanager

    monkeypatch.setenv("MNEMOS_RETENTION_INTAKE_MAX_AGE_SECONDS", "86400")
    monkeypatch.setenv("MNEMOS_RETENTION_INTAKE_BATCH_SIZE", "23")

    class IntakeRepo:
        def __init__(self):
            self.calls = []

        async def prune_intake_history(self, tx, *, older_than, limit):
            self.calls.append((tx, older_than, limit))
            return 3

    class Backend:
        def __init__(self):
            self.source_intake = IntakeRepo()

        @asynccontextmanager
        async def transactional(self):
            yield "tx"

    backend = Backend()
    backend._retention = _NonceRecordingRepo()
    from mnemos.workers import retention as worker

    monkeypatch.setattr(worker, "retention_enabled", lambda: True)
    monkeypatch.setattr(worker, "retention_sleep_seconds", lambda: 5)

    async def stop_after_sleep(seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(worker.asyncio, "sleep", stop_after_sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker.retention_worker(backend)

    _, cutoff, limit = backend.source_intake.calls[0]
    assert cutoff.endswith("Z")
    assert (limit, backend.source_intake.calls[0][0]) == (23, "tx")


@pytest.mark.asyncio
async def test_worker_skips_intake_pruning_without_the_capability(monkeypatch, caplog):
    from contextlib import asynccontextmanager

    class Backend:
        @asynccontextmanager
        async def transactional(self):
            yield "tx"

    backend = Backend()
    backend._retention = _NonceRecordingRepo()
    from mnemos.workers import retention as worker

    monkeypatch.setattr(worker, "retention_enabled", lambda: True)
    monkeypatch.setattr(worker, "retention_sleep_seconds", lambda: 5)

    async def stop_after_sleep(seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(worker.asyncio, "sleep", stop_after_sleep)
    with pytest.raises(asyncio.CancelledError):
        await worker.retention_worker(backend)
    assert "Retention intake failed" not in caplog.text
