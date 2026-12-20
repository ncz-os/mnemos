"""Driver-free unit tests for the MySQL family savepoint context manager.

Pins the O04-FIX13c behavior: when the MORPHEUS runner marks a
transaction's savepoints fatal (a transaction-fatal audit error already
rolled the whole transaction back server-side), the MySQL savepoint
context manager skips its ``ROLLBACK TO SAVEPOINT`` step and lets the
original exception propagate untouched, instead of failing with 1305
"SAVEPOINT does not exist" and replacing the original error.

These tests run on every CI worker regardless of DSN availability.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.domain.morpheus.runner import (
    _mark_savepoint_fatal,
    clear_fatal_savepoint_marks,
)
from mnemos.persistence.mysql import _MysqlTransaction


def _make_fake_conn() -> Any:
    """Build a minimal fake aiomysql connection that records cursor calls."""
    calls: list[str] = []

    class FakeCursor:
        async def execute(self, sql: str, *args: Any) -> None:
            calls.append(sql)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    class FakeConn:
        def cursor(self):
            return FakeCursor()

    fake = FakeConn()
    fake._calls = calls  # type: ignore[attr-defined]
    return fake


class TestMysqlSavepointFatalMark:
    """Verify the MySQL savepoint skips ROLLBACK TO when marked fatal."""

    def setup_method(self):
        clear_fatal_savepoint_marks()

    def teardown_method(self):
        clear_fatal_savepoint_marks()

    @pytest.mark.asyncio
    async def test_normal_savepoint_rollback_executes(self):
        """Without a fatal mark, the savepoint executes ROLLBACK TO and RELEASE."""
        conn = _make_fake_conn()
        tx = _MysqlTransaction(conn)

        original_error = ValueError("audit write failed")

        with pytest.raises(ValueError) as exc_info:
            async with tx.savepoint():
                raise original_error

        assert exc_info.value is original_error
        # The fake conn should have recorded SAVEPOINT, ROLLBACK TO, and RELEASE
        calls = conn._calls  # type: ignore[attr-defined]
        assert any("SAVEPOINT" in c for c in calls), f"missing SAVEPOINT in {calls}"
        assert any("ROLLBACK TO SAVEPOINT" in c for c in calls), f"missing ROLLBACK TO in {calls}"
        assert any("RELEASE SAVEPOINT" in c for c in calls), f"missing RELEASE in {calls}"

    @pytest.mark.asyncio
    async def test_fatal_marked_savepoint_skips_rollback(self):
        """With a fatal mark, the savepoint skips ROLLBACK TO and re-raises the original."""
        conn = _make_fake_conn()
        tx = _MysqlTransaction(conn)

        # Mark the transaction as fatal before entering the savepoint
        _mark_savepoint_fatal(tx)

        original_error = ValueError("audit write failed with deadlock 1213")

        with pytest.raises(ValueError) as exc_info:
            async with tx.savepoint():
                raise original_error

        # The ORIGINAL error must propagate, not a 1305 replacement
        assert exc_info.value is original_error
        calls = conn._calls  # type: ignore[attr-defined]
        # SAVEPOINT should have been created
        assert any("SAVEPOINT" in c for c in calls), f"missing SAVEPOINT in {calls}"
        # ROLLBACK TO must NOT have been executed (the savepoint is gone)
        assert not any("ROLLBACK TO SAVEPOINT" in c for c in calls), (
            f"ROLLBACK TO should be skipped when marked fatal: {calls}"
        )
        # RELEASE must also NOT have been executed
        assert not any("RELEASE SAVEPOINT" in c for c in calls), f"RELEASE should be skipped when marked fatal: {calls}"

    @pytest.mark.asyncio
    async def test_fatal_mark_does_not_leak_to_other_transactions(self):
        """A fatal mark on one transaction does not affect a different transaction."""
        conn_a = _make_fake_conn()
        conn_b = _make_fake_conn()
        tx_a = _MysqlTransaction(conn_a)
        tx_b = _MysqlTransaction(conn_b)

        _mark_savepoint_fatal(tx_a)

        # tx_b should still execute ROLLBACK TO normally
        with pytest.raises(ValueError):
            async with tx_b.savepoint():
                raise ValueError("normal error")

        calls_b = conn_b._calls  # type: ignore[attr-defined]
        assert any("ROLLBACK TO SAVEPOINT" in c for c in calls_b), f"tx_b should execute ROLLBACK TO: {calls_b}"

    @pytest.mark.asyncio
    async def test_savepoint_names_are_sequenced(self):
        """Each savepoint in a transaction gets a unique sequenced name."""
        conn = _make_fake_conn()
        tx = _MysqlTransaction(conn)

        async with tx.savepoint():
            pass
        async with tx.savepoint():
            pass

        calls = conn._calls  # type: ignore[attr-defined]
        savepoint_calls = [c for c in calls if c.startswith("SAVEPOINT")]
        assert len(savepoint_calls) == 2
        # Names should be different (sequenced, not reused)
        assert savepoint_calls[0] != savepoint_calls[1], f"savepoint names should be sequenced: {savepoint_calls}"


class TestCharonAuditFatalMarking:
    """The CHARON import audit writer marks transaction-fatal errors too.

    The regression this pins: a MySQL/MariaDB deadlock (1213) raised
    inside the CHARON audit savepoint rolled the whole transaction back
    server-side, so the savepoint rollback failed with 1305 and replaced
    the deadlock. Marking the transaction fatal keeps the ORIGINAL error.
    """

    def setup_method(self):
        clear_fatal_savepoint_marks()

    def teardown_method(self):
        clear_fatal_savepoint_marks()

    @pytest.mark.asyncio
    async def test_deadlock_marks_tx_and_reraises_in_on_mode(self, monkeypatch):
        """A 1213 error marks the tx fatal and re-raises even in mode on."""
        import mnemos.portability.charon as charon_mod
        from mnemos.domain.morpheus.runner import savepoint_rollback_marked

        class FakeBackend:
            audit_chain = object()

        class FakeTx:
            marked_at_unwind: bool | None = None

            def savepoint(self):
                return self

            async def __aenter__(self):
                return None

            async def __aexit__(self, *args):
                # The savepoint context manager consults the mark while it
                # unwinds, so it must already be set at this point.
                self.marked_at_unwind = savepoint_rollback_marked(self)
                return None

        tx, fail = FakeTx(), Exception(1213, "Deadlock found when trying to get lock")

        async def fake_write(*args, **kwargs):
            raise fail

        import mnemos.audit as audit_mod

        monkeypatch.setattr(audit_mod, "write_audit_entry", fake_write)
        monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
        monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-secret-for-unit-test")

        with pytest.raises(Exception) as exc_info:
            await charon_mod._write_charon_import_audit_entry(
                FakeBackend(),
                tx,
                memory_id="mid",
                content="c",
                category="facts",
                subcategory=None,
                metadata=None,
                embedding=None,
                writer_id="w",
            )
        assert exc_info.value is fail
        # Marked INSIDE the savepoint block (visible to the unwinding context
        # manager) and cleared again once the writer is done with it.
        assert tx.marked_at_unwind is True
        assert savepoint_rollback_marked(tx) is False

    @pytest.mark.asyncio
    async def test_unique_violation_does_not_mark_tx_in_on_mode(self, monkeypatch, caplog):
        """An audit-LOCAL error stays swallowable in mode on and marks nothing."""
        import logging

        import mnemos.portability.charon as charon_mod
        from mnemos.domain.morpheus.runner import savepoint_rollback_marked

        class FakeBackend:
            audit_chain = object()

        class FakeTx:
            def savepoint(self):
                return self

            async def __aenter__(self):
                return None

            async def __aexit__(self, *args):
                return None

        async def fake_write(*args, **kwargs):
            raise Exception("duplicate key value violates primary key memory_audit_chain_pkey")

        import mnemos.audit as audit_mod

        monkeypatch.setattr(audit_mod, "write_audit_entry", fake_write)
        monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
        monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-secret-for-unit-test")

        tx = FakeTx()
        with caplog.at_level(logging.WARNING, logger="mnemos.portability.charon"):
            await charon_mod._write_charon_import_audit_entry(
                FakeBackend(),
                tx,
                memory_id="mid",
                content="c",
                category="facts",
                subcategory=None,
                metadata=None,
                embedding=None,
                writer_id="w",
            )
        assert savepoint_rollback_marked(tx) is False


def _make_fake_oracle_conn() -> Any:
    """Minimal fake oracledb connection that records executed statements."""
    calls: list[str] = []

    class FakeCursor:
        def execute(self, sql: str, *args: Any) -> None:
            calls.append(sql)

        def close(self) -> None:
            pass

    class FakeConn:
        def cursor(self):
            return FakeCursor()

    fake = FakeConn()
    fake._calls = calls  # type: ignore[attr-defined]
    return fake


class TestOracleFamilySavepointFatalMark:
    """The Oracle savepoint (inherited by Db2) honors the fatal mark too."""

    def setup_method(self):
        clear_fatal_savepoint_marks()

    def teardown_method(self):
        clear_fatal_savepoint_marks()

    @pytest.mark.asyncio
    async def test_normal_savepoint_rollback_executes(self):
        from mnemos.persistence.oracle import _OracleTransaction

        conn = _make_fake_oracle_conn()
        tx = _OracleTransaction(conn)
        with pytest.raises(ValueError):
            async with tx.savepoint():
                raise ValueError("audit write failed")
        assert any("ROLLBACK TO SAVEPOINT" in c for c in conn._calls)  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_marked_savepoint_skips_rollback_to_and_keeps_original_error(self):
        from mnemos.persistence.oracle import _OracleTransaction

        conn = _make_fake_oracle_conn()
        tx = _OracleTransaction(conn)
        original = Exception("SQL0911N Reason Code 2. Deadlock or timeout detected.")
        with pytest.raises(Exception) as exc_info:
            async with tx.savepoint():
                _mark_savepoint_fatal(tx)
                raise original
        assert exc_info.value is original
        assert not any("ROLLBACK TO SAVEPOINT" in c for c in conn._calls)  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_db2_savepoint_skips_rollback_to_when_marked(self):
        from mnemos.persistence.db2 import _Db2Transaction

        conn = _make_fake_oracle_conn()
        tx = _Db2Transaction(conn)
        original = Exception("SQL0911N Reason Code 2. Deadlock or timeout detected.")
        with pytest.raises(Exception) as exc_info:
            async with tx.savepoint():
                _mark_savepoint_fatal(tx)
                raise original
        assert exc_info.value is original
        assert any(c.startswith("SAVEPOINT") and "ON ROLLBACK RETAIN CURSORS" in c for c in conn._calls)  # type: ignore[attr-defined]
        assert not any("ROLLBACK TO SAVEPOINT" in c for c in conn._calls)  # type: ignore[attr-defined]
