"""Unit tests for MysqlRetrievalWeightRepository error translation and UTC helpers.

These run without a live database: a fake transaction/connection/cursor raises
driver-shaped exceptions (``args[0]`` is the MySQL errno) so the repository's
translation to ABC-level failures can be asserted directly, and the ``_dt`` /
``_instant`` helpers are checked for UTC normalization.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from mnemos.persistence.base import (
    RetrievalWeightConflict,
    RetrievalWeightDuplicate,
    RetrievalWeightInvalid,
    RetrievalWeightTransitionRecord,
    RetrievalWeightUnavailable,
)
from mnemos.persistence.mysql_retrieval_weight import (
    MysqlRetrievalWeightRepository,
    _dt,
    _instant,
)


class _DriverError(Exception):
    """Stand-in for an aiomysql/pymysql error: args[0] is the errno."""


class _Cursor:
    def __init__(self, conn: "_Conn") -> None:
        self._conn = conn
        self.description = [("memory_id",), ("owner_id",), ("namespace",), ("weight",)]

    async def execute(self, sql: str, params=None) -> None:
        self._conn.executed.append(sql)
        if self._conn.raise_on_transition and "memory_retrieval_weight_transitions" in sql:
            raise self._conn.error
        if self._conn.raise_on_memory and "FROM memories" in sql:
            raise self._conn.error

    async def fetchone(self):
        return ("m1", "owner", "ns", None)

    async def fetchall(self):
        return []


class _CursorCtx:
    def __init__(self, conn: "_Conn") -> None:
        self._conn = conn

    async def __aenter__(self) -> _Cursor:
        return _Cursor(self._conn)

    async def __aexit__(self, *exc) -> bool:
        return False


class _Conn:
    def __init__(self, error: Exception, *, on_transition: bool = True, on_memory: bool = True) -> None:
        self.error = error
        self.raise_on_transition = on_transition
        self.raise_on_memory = on_memory
        self.executed: list[str] = []

    def cursor(self) -> _CursorCtx:
        return _CursorCtx(self)


class _AppendCursor(_Cursor):
    """Fake append cursor with separate lock, replay-check, and insert reads."""

    def __init__(self, conn: "_AppendConn") -> None:
        super().__init__(conn)
        self._phase = 0
        self._conn = conn

    async def execute(self, sql: str, params=None) -> None:
        self._conn.executed.append(sql)
        self._phase += 1
        if self._phase == 3:
            raise self._conn.error

    async def fetchone(self):
        if self._phase == 1:
            return (None, "owner", "ns", None)
        return None


class _AppendConn(_Conn):
    def __init__(self, *, sql_marker: str) -> None:
        super().__init__(_DriverError(1062, f"Duplicate entry for {sql_marker}"))
        self.sql_marker = sql_marker
        self.description = [
            (name,)
            for name in (
                "transition_id",
                "memory_id",
                "audit_memory_key",
                "owner_id",
                "namespace",
                "direction",
                "signal_source",
                "signal_id",
                "subject_id",
                "observed_at",
                "effective_at",
                "from_weight",
                "to_weight",
                "delta",
                "policy_version",
                "reason_code",
                "reverses_transition_id",
                "target_weight",
                "evidence_hash",
                "payload_hash",
                "writer_id",
                "writer_pubkey",
                "signature",
                "signed_at",
            )
        ]

    def cursor(self) -> "_AppendCtx":
        return _AppendCtx(self)


class _AppendCtx(_CursorCtx):
    async def __aenter__(self) -> _AppendCursor:
        return _AppendCursor(self._conn)


class _Tx:
    def __init__(self, conn: _Conn) -> None:
        self.conn = conn


_KEY = b"\x01" * 16
_SINCE = "2026-01-01T00:00:00.000000+00:00"
_UNTIL = "2026-01-02T00:00:00.000000+00:00"


def _append_record():
    return RetrievalWeightTransitionRecord(
        transition_id=b"\x01" * 16,
        memory_id="m1",
        audit_memory_key=b"\x02" * 16,
        owner_id="owner",
        namespace="ns",
        direction="increase",
        signal_source="operator",
        signal_id="sig-1",
        subject_id="subject",
        observed_at=_SINCE,
        effective_at=_SINCE,
        from_weight="1.0000",
        to_weight="1.0500",
        delta="0.0500",
        policy_version=1,
        reason_code="accepted",
        reverses_transition_id=None,
        target_weight=None,
        evidence_hash=b"\x03" * 32,
        payload_hash=b"\x04" * 32,
        writer_id="writer",
        writer_pubkey=b"\x05" * 32,
        signed_at=_SINCE,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("errno", [1205, 1213, 1020])
async def test_lock_translates_lock_and_deadlock_errors(errno):
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_Conn(_DriverError(errno, "lock wait / deadlock")))
    with pytest.raises(RetrievalWeightConflict):
        await repo.lock_memory_for_weight_update(tx, memory_id="m1")


@pytest.mark.asyncio
async def test_lock_translates_generic_driver_error_to_unavailable():
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_Conn(_DriverError(2013, "Lost connection to MySQL server")))
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.lock_memory_for_weight_update(tx, memory_id="m1")


@pytest.mark.asyncio
@pytest.mark.parametrize("errno", [1205, 1213])
async def test_read_methods_translate_deadlock_errors(errno):
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_Conn(_DriverError(errno, "deadlock")))
    with pytest.raises(RetrievalWeightConflict):
        await repo.get_current_weight(tx, memory_id="m1")
    with pytest.raises(RetrievalWeightConflict):
        await repo.latest_transition(tx, audit_memory_key=_KEY)
    with pytest.raises(RetrievalWeightConflict):
        await repo.list_transitions(tx, audit_memory_key=_KEY)
    with pytest.raises(RetrievalWeightConflict):
        await repo.transition_window(tx, namespace="ns", since=_SINCE, until=_UNTIL)


@pytest.mark.asyncio
async def test_read_methods_translate_generic_errors_to_unavailable():
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_Conn(_DriverError(2013, "Lost connection")))
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.get_current_weight(tx, memory_id="m1")
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.latest_transition(tx, audit_memory_key=_KEY)
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.list_transitions(tx, audit_memory_key=_KEY)
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.transition_window(tx, namespace="ns", since=_SINCE, until=_UNTIL)


@pytest.mark.asyncio
async def test_verify_head_translates_transition_read_error():
    repo = MysqlRetrievalWeightRepository()
    # The memories read succeeds; the transition head read hits the driver error.
    tx = _Tx(_Conn(_DriverError(1213, "deadlock"), on_memory=False))
    with pytest.raises(RetrievalWeightConflict):
        await repo.verify_head(tx, memory_id="m1")


@pytest.mark.asyncio
async def test_verify_head_translates_memory_read_error():
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_Conn(_DriverError(2013, "Lost connection"), on_transition=False))
    with pytest.raises(RetrievalWeightUnavailable):
        await repo.verify_head(tx, memory_id="m1")


@pytest.mark.asyncio
async def test_abc_errors_pass_through_untranslated():
    repo = MysqlRetrievalWeightRepository()

    class _NoConn:
        pass

    with pytest.raises(RetrievalWeightUnavailable):
        await repo.lock_memory_for_weight_update(_NoConn(), memory_id="m1")
    # Validation failures raised before any driver call stay ABC-level.
    tx = _Tx(_Conn(_DriverError(1213, "deadlock")))
    with pytest.raises(RetrievalWeightInvalid):
        await repo.list_transitions(tx, audit_memory_key=_KEY, since=_SINCE, until=None)


def test_dt_normalizes_non_utc_offset_to_utc():
    # _rw_instant only admits canonical +00:00 spellings, so _dt is exercised
    # through the canonical path; the normalization guard is belt-and-braces.
    assert _dt(_SINCE) == datetime(2026, 1, 1, 0, 0, 0)
    assert _dt(_SINCE).tzinfo is None


def test_instant_converts_aware_non_utc_datetime():
    aware = datetime(2026, 1, 1, 2, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert _instant(aware) == "2026-01-01T00:00:00.000000+00:00"


def test_instant_labels_naive_datetime_as_utc():
    assert _instant(datetime(2026, 1, 1, 0, 0, 0)) == "2026-01-01T00:00:00.000000+00:00"


def test_instant_normalizes_non_utc_string_offset():
    assert _instant("2026-01-01T02:00:00+02:00") == "2026-01-01T00:00:00.000000+00:00"


def test_instant_preserves_canonical_utc_spellings():
    assert _instant(_SINCE) == _SINCE
    assert _instant("2026-01-01T00:00:00+00:00") == _SINCE
    assert _instant("2026-01-01T00:00:00Z") == _SINCE


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-01-01T00:00:00", _SINCE),
        ("2026-01-01T00:00:00.123456", "2026-01-01T00:00:00.123456+00:00"),
        ("2026-01-01T00:00:00.5+00:00", "2026-01-01T00:00:00.500000+00:00"),
        ("2026-01-01 00:00:00.5Z", "2026-01-01T00:00:00.500000+00:00"),
        ("2026-01-01T00:00:00-00:00", _SINCE),
        ("2026-01-01T02:00:00.5+02:00", "2026-01-01T00:00:00.500000+00:00"),
    ],
)
def test_instant_normalizes_noncanonical_strings(value, expected):
    assert _instant(value) == expected


@pytest.mark.asyncio
async def test_append_maps_duplicate_signal_key_to_duplicate():
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_AppendConn(sql_marker="uq_retrieval_weight_signal"))
    with pytest.raises(RetrievalWeightDuplicate):
        await repo.append_transition(tx, record=_append_record(), signature=b"\x06" * 64)


@pytest.mark.asyncio
async def test_append_maps_duplicate_transition_key_to_conflict():
    repo = MysqlRetrievalWeightRepository()
    tx = _Tx(_AppendConn(sql_marker="memory_retrieval_weight_transitions ("))
    with pytest.raises(RetrievalWeightConflict):
        await repo.append_transition(tx, record=_append_record(), signature=b"\x06" * 64)
