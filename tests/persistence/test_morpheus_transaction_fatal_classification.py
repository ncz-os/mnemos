"""Driver-free unit tests for the MORPHEUS runner transaction-fatal classifier.

Pins the behavior of ``_is_transaction_fatal_error``, ``_mark_savepoint_fatal``,
``clear_fatal_savepoint_marks``, and ``savepoint_rollback_marked`` from
``mnemos/domain/morpheus/runner.py`` without requiring any database connection.

These tests run on every CI worker regardless of DSN availability.
"""

from __future__ import annotations


class TestIsTransactionFatalError:
    """Verify the transaction-fatal error classifier."""

    def test_mysql_deadlock_1213_via_errno_attribute(self):
        """MySQL deadlock 1213 detected via .errno attribute."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("Deadlock found when trying to get lock")
        exc.errno = 1213
        assert _is_transaction_fatal_error(exc) is True

    def test_mysql_lock_wait_timeout_1205_via_errno(self):
        """MySQL lock wait timeout 1205 detected via .errno attribute."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("Lock wait timeout exceeded")
        exc.errno = 1205
        assert _is_transaction_fatal_error(exc) is True

    def test_mysql_er_checkread_1020_via_errno(self):
        """MySQL ER_CHECKREAD 1020 detected via .errno attribute."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("Haomm retry transaction")
        exc.errno = 1020
        assert _is_transaction_fatal_error(exc) is True

    def test_mysql_deadlock_1213_via_args_zero(self):
        """pymysql/aiomysql OperationalError(1213, 'Deadlock ...') — errno is args[0]."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        # pymysql raises OperationalError(1213, "Deadlock found ...")
        # The errno is args[0] as an int, not an .errno attribute.
        exc = Exception(1213, "Deadlock found when trying to get lock; try restarting transaction")
        assert _is_transaction_fatal_error(exc) is True

    def test_mysql_lock_timeout_1205_via_args_zero(self):
        """pymysql/aiomysql OperationalError(1205, 'Lock wait timeout ...') — errno is args[0]."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception(1205, "Lock wait timeout exceeded; try restarting transaction")
        assert _is_transaction_fatal_error(exc) is True

    def test_postgres_deadlock_40p01_via_sqlstate(self):
        """Postgres deadlock detected via .sqlstate attribute."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("deadlock detected")
        exc.sqlstate = "40P01"
        assert _is_transaction_fatal_error(exc) is True

    def test_postgres_read_only_sql_transaction_25p02(self):
        """Postgres aborted-transaction state 25P02 detected."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("current transaction is aborted")
        exc.sqlstate = "25P02"
        assert _is_transaction_fatal_error(exc) is True

    def test_postgres_serialization_failure_40001(self):
        """Postgres serialization failure 40001 detected."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("could not serialize access due to concurrent update")
        exc.sqlstate = "40001"
        assert _is_transaction_fatal_error(exc) is True

    def test_oracle_deadlock_ora_00060(self):
        """Oracle ORA-00060 deadlock detected via message text."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("ORA-00060: deadlock detected while waiting for resource")
        assert _is_transaction_fatal_error(exc) is True

    def test_db2_deadlock_sql0911n(self):
        """Db2 SQL0911N deadlock detected via message text."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("DB2 SQL0911N (Reason Code 00E79008)")
        assert _is_transaction_fatal_error(exc) is True

    def test_non_fatal_error_returns_false(self):
        """A non-fatal error (e.g. unique constraint violation) is not transaction-fatal."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("duplicate key value violates unique constraint")
        exc.sqlstate = "23505"
        assert _is_transaction_fatal_error(exc) is False

    def test_generic_exception_returns_false(self):
        """A plain Exception with no SQL attributes is not transaction-fatal."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("something went wrong")
        assert _is_transaction_fatal_error(exc) is False

    def test_boolean_args_zero_not_treated_as_errno(self):
        """args[0] == True (bool) is not treated as an errno (bool is subclass of int)."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        # True is 1, False is 0 — neither is a fatal errno.
        exc = Exception(True, "some message")
        assert _is_transaction_fatal_error(exc) is False

    def test_pgcode_attribute_fallback(self):
        """asyncpg uses .pgcode instead of .sqlstate."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        exc = Exception("deadlock detected")
        exc.pgcode = "40P01"
        assert _is_transaction_fatal_error(exc) is True

    def test_errno_takes_precedence_over_string_match(self):
        """Structured errno attribute is checked before string matching."""
        from mnemos.domain.morpheus.runner import _is_transaction_fatal_error

        # An exception with errno=1213 but a message that doesn't contain
        # any of the string patterns should still be classified as fatal.
        exc = Exception("generic message")
        exc.errno = 1213
        assert _is_transaction_fatal_error(exc) is True


class TestSavepointMarking:
    """Verify the fatal-savepoint mark set and its lifecycle."""

    def test_mark_and_query(self):
        """_mark_savepoint_fatal adds the tx id; savepoint_rollback_marked returns True."""
        from mnemos.domain.morpheus.runner import (
            _mark_savepoint_fatal,
            clear_fatal_savepoint_marks,
            savepoint_rollback_marked,
        )

        clear_fatal_savepoint_marks()
        tx = object()
        assert savepoint_rollback_marked(tx) is False
        _mark_savepoint_fatal(tx)
        assert savepoint_rollback_marked(tx) is True
        clear_fatal_savepoint_marks()

    def test_clear_removes_all_marks(self):
        """clear_fatal_savepoint_marks drops every recorded mark."""
        from mnemos.domain.morpheus.runner import (
            _mark_savepoint_fatal,
            clear_fatal_savepoint_marks,
            savepoint_rollback_marked,
        )

        clear_fatal_savepoint_marks()
        tx_a = object()
        tx_b = object()
        _mark_savepoint_fatal(tx_a)
        _mark_savepoint_fatal(tx_b)
        assert savepoint_rollback_marked(tx_a) is True
        assert savepoint_rollback_marked(tx_b) is True
        clear_fatal_savepoint_marks()
        assert savepoint_rollback_marked(tx_a) is False
        assert savepoint_rollback_marked(tx_b) is False

    def test_mark_is_idempotent(self):
        """Marking the same tx twice does not corrupt the set."""
        from mnemos.domain.morpheus.runner import (
            _mark_savepoint_fatal,
            clear_fatal_savepoint_marks,
            savepoint_rollback_marked,
        )

        clear_fatal_savepoint_marks()
        tx = object()
        _mark_savepoint_fatal(tx)
        _mark_savepoint_fatal(tx)
        assert savepoint_rollback_marked(tx) is True
        clear_fatal_savepoint_marks()

    def test_none_tx_is_not_marked(self):
        """_mark_savepoint_fatal(None) is a no-op; savepoint_rollback_marked(None) is False."""
        from mnemos.domain.morpheus.runner import (
            _mark_savepoint_fatal,
            clear_fatal_savepoint_marks,
            savepoint_rollback_marked,
        )

        clear_fatal_savepoint_marks()
        _mark_savepoint_fatal(None)
        assert savepoint_rollback_marked(None) is False
