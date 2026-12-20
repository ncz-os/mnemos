"""Unit tests for the aiomysql bytes escape patch.

The patch restores a callable bytes escape on the aiomysql connection module
when PyMySQL >= 1.2 has turned escape_bytes_prefixed into a plain string.
"""

from __future__ import annotations

import pytest


aiomysql = pytest.importorskip("aiomysql", reason="aiomysql driver not installed")


def test_ensure_aiomysql_bytes_escape_exists_and_is_callable():
    """Test that the patch function exists and is callable."""
    from mnemos.persistence.mysql import _ensure_aiomysql_bytes_escape

    # Verify the function exists and is callable
    assert callable(_ensure_aiomysql_bytes_escape)

    # Call it - it should be idempotent and not raise
    _ensure_aiomysql_bytes_escape()


def test_ensure_aiomysql_bytes_escape_is_idempotent():
    """Test that calling the patch multiple times is safe."""
    from mnemos.persistence.mysql import _ensure_aiomysql_bytes_escape

    # Call it multiple times - should not raise
    _ensure_aiomysql_bytes_escape()
    _ensure_aiomysql_bytes_escape()
    _ensure_aiomysql_bytes_escape()

    # If we got here without exception, the test passes


def test_ensure_aiomysql_bytes_escape_reinstalls_when_string():
    """Test that the patch reinstalls a callable when escape_bytes_prefixed is a string.

    PyMySQL >= 1.2 changed escape_bytes_prefixed from a callable to a plain string.
    The patch must detect this and restore a callable version.
    """
    import mnemos.persistence.mysql as mysql_mod

    # Save original
    original_value = getattr(aiomysql.connection, "escape_bytes_prefixed", None)

    try:
        # Set escape_bytes_prefixed to a string (simulating PyMySQL >= 1.2 behavior)
        aiomysql.connection.escape_bytes_prefixed = "DO NOT IMPORT THIS!!!"

        # Call the patch - it should install a callable
        mysql_mod._ensure_aiomysql_bytes_escape()

        # Verify it's now callable
        assert callable(aiomysql.connection.escape_bytes_prefixed)
    finally:
        # Restore original
        if original_value is not None:
            aiomysql.connection.escape_bytes_prefixed = original_value
        else:
            # Remove the attribute if it didn't exist
            if hasattr(aiomysql.connection, "escape_bytes_prefixed"):
                delattr(aiomysql.connection, "escape_bytes_prefixed")


def test_ensure_aiomysql_bytes_escape_leaves_callable_untouched():
    """Test that the patch leaves an existing callable untouched."""
    import mnemos.persistence.mysql as mysql_mod

    # Create a callable to test with
    def original_callable(x):
        return b"escaped"

    # Save original
    original_value = getattr(aiomysql.connection, "escape_bytes_prefixed", None)

    try:
        # Set escape_bytes_prefixed to our test callable
        aiomysql.connection.escape_bytes_prefixed = original_callable

        # Call the patch
        mysql_mod._ensure_aiomysql_bytes_escape()

        # Verify it's still the same callable (untouched)
        assert aiomysql.connection.escape_bytes_prefixed is original_callable
    finally:
        # Restore original
        if original_value is not None:
            aiomysql.connection.escape_bytes_prefixed = original_value
        else:
            # Remove the attribute if it didn't exist
            if hasattr(aiomysql.connection, "escape_bytes_prefixed"):
                delattr(aiomysql.connection, "escape_bytes_prefixed")
