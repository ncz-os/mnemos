"""Db2 webhook repository — driver-free unit tests for the Db2-native overrides.

The live Db2 arm of ``tests/test_db2_webhook_repository.py`` only runs when
``MNEMOS_TEST_DB2`` names a reachable instance, so the dialect shape of the
Db2-native webhook overrides went unexercised everywhere else. These tests
run on every host (no ``ibm_db_dbi``, no database) and pin the properties
that the live arm depends on:

* the subscription INSERT emits no Oracle ``RETURNING .. INTO``
  clause and needs no OUT bind — ``ibm_db_dbi`` has neither, and
  ``_Db2AsyncCursor`` carries no ``var`` method, which is what used to raise
  ``AttributeError: '_Db2AsyncCursor' object has no attribute 'var'``;
* the value read back after the INSERT is the value the column stored,
  not a value invented by the application clock;
* revoke reports the UPDATE's own matched-row fence, so a second revoke
  (or an out-of-scope id) that matches nothing reports ``False``;
* the chain-repair sweep is a single searched UPDATE with no correlation
  name on the target table, because Db2 LUW rejects an alias there,
  while keeping the never-steal-an-unexpired-lease guard in the WHERE
  clause;
* the inherited Oracle methods that Db2 does reuse still reach the cursor
  layer with statements the translator can rewrite — positional ``?`` binds
  only, no Oracle timestamp spelling.

The fake cursor below is deliberately dumb: it records what was sent and
nothing more. Anything the repository asks the driver for that the fake does
not model raises ``AttributeError``, which is the same failure mode a real
``ibm_db_dbi`` cursor produces for an unsupported call.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.db2 import Db2WebhookRepository


class _FakeSyncCursor:
    """Records executed SQL and replays canned results; no ``var`` on purpose.

    Every ``execute`` pops the next canned ``(description, rows)`` entry and
    serves it to ``fetchone`` / ``fetchall``. A method that issues a DML
    statement followed by a read-back therefore sees the DML's empty result
    and then the read-back's row, exactly as a real cursor does.
    """

    def __init__(self, results: list[tuple[tuple[str, ...], list[tuple[Any, ...]]]]) -> None:
        self.calls: list[dict[str, Any]] = []
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.rowcount = 0
        self.closed = False
        self._results = list(results)
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self.calls.append({"sql": sql, "params": params})
        columns, rows = self._results.pop(0) if self._results else (("created_at",), [])
        self.description = columns
        self._rows = list(rows)
        self.rowcount = len(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def close(self) -> None:
        self.closed = True


class _FakeConn:
    def __init__(self, cursor: _FakeSyncCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeSyncCursor:
        return self._cursor


def _run(repo_method: Any, cursor: _FakeSyncCursor, *args: Any, **kwargs: Any) -> Any:
    """Drive one repository method against the fake cursor."""
    tx = SimpleNamespace(conn=_FakeConn(cursor))
    return asyncio.run(getattr(Db2WebhookRepository(), repo_method)(tx, *args, **kwargs))


def test_create_subscription_emits_no_returning_and_no_out_bind() -> None:
    """The INSERT is a plain Db2 INSERT; ``created_at`` is read back by id."""
    cursor = _FakeSyncCursor(
        [
            (("x",), []),  # the INSERT itself returns no rows
            (("created_at",), [(datetime(2026, 12, 9, 8, 30, 15),)]),
        ]
    )
    record = _run(
        "create_subscription",
        cursor,
        subscription_id="sub-1",
        url="https://example.test/hook",
        events=("memory.created", "consultation.completed"),
        secret="top-secret",
        description="my subscription",
        owner_id="owner-a",
        namespace="ns-a",
    )

    insert_sql, insert_params = cursor.calls[0]["sql"], cursor.calls[0]["params"]
    assert "RETURNING" not in insert_sql.upper()
    assert ":id" not in insert_sql
    assert insert_params == (
        "sub-1",
        "https://example.test/hook",
        json.dumps(["memory.created", "consultation.completed"], separators=(",", ":")),
        "top-secret",
        "my subscription",
        "owner-a",
        "ns-a",
    )
    # The read-back is keyed on the id the CALLER supplied, in the same tx.
    readback_sql, readback_params = cursor.calls[1]["sql"], cursor.calls[1]["params"]
    assert "SELECT created_at FROM webhook_subscriptions" in readback_sql
    assert readback_params == ("sub-1",)
    assert cursor.closed is True

    assert record.id == "sub-1"
    assert record.url == "https://example.test/hook"
    assert record.events == ("memory.created", "consultation.completed")
    assert record.description == "my subscription"
    assert record.owner_id == "owner-a"
    assert record.namespace == "ns-a"
    assert record.revoked is False
    assert record.revoked_at is None
    # The stored column value, not the application clock: a naive TIMESTAMP
    # is read as the UTC instant the column stores.
    assert record.created == datetime(2026, 12, 9, 8, 30, 15, tzinfo=timezone.utc)


def test_create_subscription_surfaces_a_missing_readback_row() -> None:
    """A vanished row is an error, not a silently invented timestamp."""
    cursor = _FakeSyncCursor([(("x",), []), (("created_at",), [])])
    # First entry is the INSERT (no rows expected), second the read-back.
    with pytest.raises(RuntimeError, match="created_at"):
        _run(
            "create_subscription",
            cursor,
            subscription_id="sub-gone",
            url="https://example.test/hook",
            events=("memory.created",),
            secret="s",
            description=None,
            owner_id="owner-a",
            namespace="default",
        )


@pytest.mark.parametrize(
    ("affected", "expected"),
    [
        (1, True),
        (0, False),
    ],
)
def test_revoke_subscription_reports_the_update_fence(affected: int, expected: bool) -> None:
    """Revoke is ``True`` only when this call flips active to revoked.

    The UPDATE carries the ``revoked = 0`` fence plus the scope
    predicates, so a second revoke of an already-revoked subscription —
    or an id that is missing or out of scope — matches no row. The
    method reports the UPDATE's own rowcount, never the row's post-image
    (which would still read revoked on a second call).
    """
    cursor = _FakeSyncCursor([])
    original_execute = cursor.execute

    def _execute_and_fix(sql: str, params: Any = None) -> None:
        # The fake derives rowcount from canned rows, but an UPDATE
        # reports matched rows, not result rows: apply the driver's
        # count after the canned execute runs.
        original_execute(sql, params)
        cursor.rowcount = affected

    cursor.execute = _execute_and_fix  # type: ignore[method-assign]
    result = _run(
        "revoke_subscription",
        cursor,
        subscription_id="sub-1",
        owner_id="owner-a",
        namespace="ns-a",
    )
    assert result is expected

    update_sql, update_params = cursor.calls[0]["sql"], cursor.calls[0]["params"]
    assert "RETURNING" not in update_sql.upper()
    assert "CURRENT TIMESTAMP" in update_sql.upper()
    assert "revoked = 0" in update_sql
    assert update_params == ("sub-1", "owner-a", "ns-a")
    assert len(cursor.calls) == 1


def test_revoke_subscription_rejects_a_partial_scope() -> None:
    """The scope guard runs before any SQL, exactly as Oracle's does."""
    cursor = _FakeSyncCursor([])
    with pytest.raises(ValueError, match="both owner_id and namespace"):
        _run(
            "revoke_subscription",
            cursor,
            subscription_id="sub-1",
            owner_id="owner-a",
            namespace=None,
        )
    assert cursor.calls == []


def test_repair_delivery_chains_is_a_single_unaliased_update() -> None:
    """Db2 LUW rejects a correlation name on a searched UPDATE target.

    The sweep is one searched UPDATE with no alias on the target table,
    carrying the same candidate predicate the Oracle parent uses: live
    statuses, not superseded, the never-steal-an-unexpired-lease guard,
    and the two obsolete-by-peer EXISTS arms. The rowcount is the
    repaired count.
    """
    cursor = _FakeSyncCursor(
        [
            (("1",), [("row",), ("row",)]),  # UPDATE reports 2 matched rows
        ]
    )
    repaired = _run("repair_delivery_chains", cursor)
    assert repaired == 2

    assert len(cursor.calls) == 1
    update_sql = cursor.calls[0]["sql"]
    assert update_sql.lstrip().startswith("UPDATE webhook_deliveries")
    assert "UPDATE webhook_deliveries d" not in update_sql
    assert "abandoned" in update_sql
    assert "superseded = 1" in update_sql
    assert "lease_token = NULL" in update_sql
    # The lease guard sits in the WHERE clause.
    assert "(lease_token IS NULL OR lease_expires_at < CURRENT TIMESTAMP)" in update_sql
    # Obsolete-by-peer conditions are the same two EXISTS arms Oracle uses.
    assert "newer.attempt_num > webhook_deliveries.attempt_num" in update_sql
    assert "peer.status = 'succeeded'" in update_sql


def test_repair_delivery_chains_counts_nothing_when_nothing_is_repair_eligible() -> None:
    """An empty candidate set terminalizes zero rows."""
    cursor = _FakeSyncCursor([(("1",), [])])
    assert _run("repair_delivery_chains", cursor) == 0
    assert len(cursor.calls) == 1
    assert cursor.calls[0]["sql"].lstrip().startswith("UPDATE")


@pytest.mark.parametrize(
    ("method", "kwargs"),
    [
        (
            "list_subscriptions",
            {"owner_id": "owner-a", "namespace": "ns-a", "include_revoked": False, "limit": 10},
        ),
        (
            "list_subscriptions_page",
            {"owner_id": "owner-a", "namespace": "ns-a", "include_revoked": True, "limit": 10},
        ),
    ],
)
def test_inherited_listing_methods_send_translatable_sql(method: str, kwargs: dict[str, Any]) -> None:
    """The listing paths Db2 reuses emit SQL the cursor layer can rewrite.

    ``ibm_db_dbi`` takes positional ``?`` binds only, so every statement the
    repository sends must survive ``_adapt_oracle_to_db2`` — no ``:name``
    binds, no Oracle timestamp spelling.
    """
    from mnemos.persistence.db2 import _adapt_oracle_to_db2

    columns = (
        "id",
        "url",
        "events",
        "description",
        "owner_id",
        "namespace",
        "created_at",
        "revoked",
        "revoked_at",
    )
    cursor = _FakeSyncCursor([(tuple(columns), [])])
    _run(method, cursor, **kwargs)

    assert cursor.calls, "the listing method issued no statement"
    for call in cursor.calls:
        adapted_sql, adapted_params = _adapt_oracle_to_db2(call["sql"], call["params"])
        assert ":" not in adapted_sql.replace("::", "")
        assert "SYSTIMESTAMP" not in adapted_sql.upper()
        assert "TIMESTAMP WITH TIME ZONE" not in adapted_sql.upper()
        assert adapted_sql.count("?") == len(adapted_params)
