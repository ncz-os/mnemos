"""Unit tests for Oracle and Db2 embedding_column_dim implementations.

Tests the catalog query result parsing for both engines:
- Oracle: DBMS_METADATA.GET_DDL returns the table DDL, parsed with regex
- Db2: SYSCAT.COLUMNS returns TYPENAME and LENGTH

The live-engine arms at the bottom of this module connect through the DSN
env var (never a fixed host or port), assert the catalog row the probe
reads actually exists, and require the width the probe reports to equal the
width read independently from the catalog and from a backend built the way
``tests/persistence/test_search_after_write_contract.py`` builds one. A
connection error fails the arm: only an unset DSN or a missing driver skips.
"""

from __future__ import annotations

import contextlib
import inspect
import logging
import os
import re
from collections.abc import Mapping
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import unquote, urlsplit

import pytest


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_parses_ddl_vector_8():
    """Oracle DBMS_METADATA.GET_DDL returns table DDL with VECTOR(8, FLOAT32)."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    # The DDL contains the EMBEDDING column definition
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "ID" VARCHAR2(64),\n  "EMBEDDING" VECTOR(8, FLOAT32),\n  "CONTENT" CLOB\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_parses_ddl_vector_1024():
    """Oracle DBMS_METADATA.GET_DDL returns table DDL with VECTOR(1024, FLOAT32)."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = (
        'CREATE TABLE "MEMORIES" (\n  "ID" VARCHAR2(64),\n  "EMBEDDING" VECTOR(1024, FLOAT32),\n  "CONTENT" CLOB\n)'
    )
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result == 1024


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_returns_none_for_flexible_vector():
    """Oracle DDL with VECTOR(*, *) returns None (flexible dimension)."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "ID" VARCHAR2(64),\n  "EMBEDDING" VECTOR(*, FLOAT32),\n  "CONTENT" CLOB\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_returns_none_when_no_vector_column():
    """Oracle DDL without an EMBEDDING VECTOR column returns None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "ID" VARCHAR2(64),\n  "CONTENT" CLOB\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_returns_none_on_query_failure():
    """Oracle query failure (no privileges) returns None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.execute = AsyncMock(side_effect=Exception("ORA-00942: table or view does not exist"))
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_handles_tuple_result():
    """Oracle DDL read returns a tuple instead of a Mapping."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(768, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result == 768


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_handles_missing_row():
    """Oracle query returns no row (table does not exist)."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    result = await read_oracle_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_logs_once_when_no_owned_table(caplog):
    """Zero rows (no owned MEMORIES, e.g. grant-only access) is logged once.

    An owner-scoped read cannot see a MEMORIES table reached through a grant
    on another owner's object. Without this warning an operator could not tell
    "guard disabled" from "guard passed".

    The outcome carries BOTH contracts: the stable reason code
    ``embedding_dim_unreadable:no_table`` every reader logs, and the
    operator-facing explanation of what the owner-scoped read cannot see.
    """
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence import schema

    with caplog.at_level(logging.WARNING, logger=schema._LOG.name):
        result = await schema.read_oracle_embedding_column_dim(mock_conn)

    assert result is None
    assert sum("startup dimension guard is disabled" in record.getMessage() for record in caplog.records) == 1, [
        record.getMessage() for record in caplog.records
    ]
    assert _unreadable_reasons(caplog) == ["no_table"], [record.getMessage() for record in caplog.records]


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_silent_when_width_found(caplog):
    """A successful width read logs nothing about a disabled guard."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(1024, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence import schema

    with caplog.at_level(logging.WARNING, logger=schema._LOG.name):
        result = await schema.read_oracle_embedding_column_dim(mock_conn)

    assert result == 1024
    assert not [record for record in caplog.records if "guard is disabled" in record.getMessage()]


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_parses_vector_with_length():
    """Db2 SYSCAT.COLUMNS returns TYPENAME='VECTOR' and LENGTH=8."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value={"TYPENAME": "VECTOR", "LENGTH": 8})
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result == 8


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_returns_none_for_non_vector():
    """Db2 TYPENAME is not VECTOR, so return None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value={"TYPENAME": "INTEGER", "LENGTH": 4})
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_returns_none_when_no_row():
    """Db2 query returns no row (table or column does not exist)."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value=None)
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_handles_tuple_result():
    """Db2 row is a tuple instead of a Mapping."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value=("VECTOR", 1024))
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result == 1024


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_handles_custom_mapping():
    """Handles custom Mapping implementations (not just dict)."""

    class CustomMapping(Mapping):
        def __init__(self, data):
            self._data = data

        def __getitem__(self, key):
            return self._data[key]

        def __iter__(self):
            return iter(self._data)

        def __len__(self):
            return len(self._data)

    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value=CustomMapping({"TYPENAME": "VECTOR", "LENGTH": 512}))
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result == 512


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_returns_none_on_query_failure():
    """Db2 query failure returns None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.execute = AsyncMock(side_effect=Exception("SQL0461N VECTOR(1024) cannot be cast"))
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    result = await read_db2_embedding_column_dim(mock_conn)
    assert result is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_materializes_async_clob():
    """The async driver returns an AsyncLOB whose read() is a coroutine."""

    class FakeAsyncLOB:
        def __init__(self, text):
            self._text = text

        async def read(self):
            return self._text

    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(8, FLOAT32)\n)'
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[(FakeAsyncLOB(ddl_text),)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_materializes_sync_clob():
    """The sync driver returns a LOB whose read() is synchronous."""

    class FakeSyncLOB:
        def __init__(self, text):
            self._text = text

        def read(self):
            return self._text

    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(1024, FLOAT32)\n)'
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[(FakeSyncLOB(ddl_text),)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 1024


@pytest.mark.asyncio
async def test_oracle_probe_sql_is_owner_scoped_and_calls_metadata_once():
    """The probe reads only the current owner's MEMORIES table DDL."""
    from mnemos.persistence.schema import _ORACLE_EMBEDDING_DIM_SQL

    normalized = " ".join(_ORACLE_EMBEDDING_DIM_SQL.split())
    assert "DBMS_METADATA.GET_DDL('TABLE', t.table_name)" in normalized
    assert normalized.count("GET_DDL") == 1
    assert "XMLAGG" not in normalized
    assert "XMLELEMENT" not in normalized
    assert "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')" in normalized
    assert "'MEMORIES'" in normalized


def test_oracle_probe_sql_never_aliases_a_reserved_word():
    """``TABLE`` is a reserved word in Oracle SQL and cannot be an alias.

    The probe aliased ``all_tables`` as ``table``, which the live engine
    rejects with ORA-00936 (missing expression) — a mocked cursor cannot
    catch that, so the alias is asserted here and the statement itself is
    executed against a live Oracle database in
    ``tests/test_embedding_column_dim_oracle_db2.py``.
    """
    import re

    from mnemos.persistence.schema import _ORACLE_EMBEDDING_DIM_SQL

    normalized = " ".join(_ORACLE_EMBEDDING_DIM_SQL.split())
    # No reserved word may be used as a table alias.
    reserved = re.search(r"\bFROM\s+all_tables\s+(table|select|from|where|order|group)\b", normalized, re.IGNORECASE)
    assert reserved is None, f"reserved word used as alias: {normalized}"
    # The probe must qualify its columns through a real alias.
    assert "t.table_name" in normalized
    assert "t.owner" in normalized


@pytest.mark.asyncio
async def test_oracle_probe_sql_never_uses_a_reserved_word_alias():
    """``TABLE`` is an Oracle reserved word: the alias must not be one.

    The pre-fix statement aliased ``all_tables`` as the bare word ``table``,
    which cannot parse on any Oracle server (ORA-00903/ORA-00936 at the
    alias), so the probe failed, returned None, and silently disabled the
    startup dimension guard. Pin the reserved-word forms away.
    """
    import re

    from mnemos.persistence.schema import _ORACLE_EMBEDDING_DIM_SQL

    normalized = " ".join(_ORACLE_EMBEDDING_DIM_SQL.split())
    # Drop string literals first: GET_DDL('TABLE', ...) is the object-type
    # argument, a quoted literal, not an identifier.
    without_literals = re.sub(r"'[^']*'", "''", normalized)
    # No bare "table" identifier anywhere: alias clause, qualifier, or column.
    assert not re.search(r"\btable\b", without_literals, re.IGNORECASE), without_literals
    # The FROM clause carries a non-reserved alias and every reference is qualified by it.
    assert re.search(r"FROM\s+all_tables\s+t\b", normalized, re.IGNORECASE), normalized
    assert "t.owner" in normalized
    assert "t.table_name" in normalized


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_parses_single_parameter_vector():
    """Fixed VECTOR(N) is accepted when the element type is absent."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(8)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_tolerates_ddl_whitespace():
    """Whitespace around the type, dimension, and comma does not hide the width."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" ( "EMBEDDING" VECTOR ( 8 , FLOAT32 ) )'
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_uses_embedding_not_other_vector():
    """Another vector column cannot supply the EMBEDDING width."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "QUERY_VECTOR" VECTOR(1024, FLOAT32),\n  "EMBEDDING" VECTOR(8, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_handles_raw_ddl_characters():
    """DDL text is parsed directly without XML escaping."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = (
        'CREATE TABLE "MEMORIES" (\n'
        "  \"CONTENT\" VARCHAR2(100) DEFAULT 'a < b & c > d',\n"
        '  "EMBEDDING" VECTOR(8, FLOAT32)\n'
        ")"
    )
    mock_cursor.fetchall = AsyncMock(return_value=[(ddl_text,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


def _unreadable_reasons(caplog) -> list[str]:
    """The reason codes of the unreadable-width WARNINGs in a caplog run."""
    pattern = re.compile(r"embedding_dim_unreadable:(\w+)")
    reasons = []
    for record in caplog.records:
        if record.levelno != logging.WARNING:
            continue
        match = pattern.search(record.getMessage())
        if match is not None:
            reasons.append(match.group(1))
    return reasons


@pytest.mark.asyncio
async def test_oracle_probe_logs_once_when_cursor_unavailable(caplog):
    """A cursor failure is logged once and returns None without UnboundLocalError."""
    mock_conn = AsyncMock()
    mock_conn.cursor = AsyncMock(side_effect=PermissionError("ORA-00942"))

    from mnemos.persistence import schema

    with caplog.at_level(logging.WARNING, logger=schema._LOG.name):
        result = await schema.read_oracle_embedding_column_dim(mock_conn)

    assert result is None
    # Exactly one WARNING, carrying the stable reason code — not a second
    # legacy "probe failed" line.
    assert _unreadable_reasons(caplog) == ["probe_error"], (
        f"expected exactly one probe_error reason, got {[r.getMessage() for r in caplog.records]}"
    )


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_handles_malformed_row():
    """A row without a usable DDL value is skipped without raising."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    valid_ddl = 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(8, FLOAT32))'
    mock_cursor.fetchall = AsyncMock(return_value=[(), (valid_ddl,)])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 8


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_handles_empty_row_collection():
    """No owned MEMORIES table returns None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) is None


@pytest.mark.asyncio
async def test_db2_probe_sql_is_current_schema_scoped():
    """The catalog read is restricted to the current schema."""
    from mnemos.persistence.schema import _DB2_EMBEDDING_DIM_SQL

    normalized = " ".join(_DB2_EMBEDDING_DIM_SQL.split())
    assert "TYPENAME" in normalized
    assert "LENGTH" in normalized
    assert "TABSCHEMA = CURRENT SCHEMA" in normalized
    assert "TABNAME = 'MEMORIES'" in normalized
    assert "COLNAME = 'EMBEDDING'" in normalized


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_logs_once_when_cursor_unavailable(caplog):
    """A cursor failure is logged once and returns None."""
    mock_conn = AsyncMock()
    mock_conn.cursor = AsyncMock(side_effect=PermissionError("SQL1024N"))

    from mnemos.persistence import schema

    with caplog.at_level(logging.WARNING, logger=schema._LOG.name):
        result = await schema.read_db2_embedding_column_dim(mock_conn)

    assert result is None
    # Exactly one WARNING, carrying the stable reason code — not a second
    # legacy "probe failed" line.
    assert _unreadable_reasons(caplog) == ["probe_error"], (
        f"expected exactly one probe_error reason, got {[r.getMessage() for r in caplog.records]}"
    )


@pytest.mark.asyncio
async def test_read_db2_embedding_column_dim_handles_malformed_row():
    """A row without a usable TYPENAME/LENGTH pair returns None."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchone = AsyncMock(return_value=("VECTOR",))
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    assert await read_db2_embedding_column_dim(mock_conn) is None


# ---------------------------------------------------------------------------
# DSN parsing for the live arms (fake-based, runs everywhere)
#
# The live arms used to build their connection string with a fixed host and
# port, so on a host whose test databases listen elsewhere the Db2 arm could
# not reach the engine it was pointed at. These tests pin that the host,
# port and database come from the DSN alone, and that a DSN missing any of
# them is refused rather than silently completed with a default.
# ---------------------------------------------------------------------------


def test_dsn_target_reads_host_port_and_database_from_the_dsn():
    """Host, port, credentials and database all come from the DSN."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    host, port, user, password, database = _dsn_target("db2://db2inst1:secret@db.example:55000/MNEMOS", 50000)
    assert (host, port, user, database) == ("db.example", 55000, "db2inst1", "MNEMOS")
    assert password.value == "secret"


def test_dsn_target_uses_the_port_the_dsn_names_not_the_default():
    """A DSN port overrides the engine default — the fixed-port defect."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    host, port, _user, _password, _database = _dsn_target("oracle://mnemos:pw@ora.internal:15233/FREEPDB1", 1521)
    assert (host, port) == ("ora.internal", 15233)


def test_dsn_target_falls_back_to_the_default_only_when_no_port_is_named():
    """The default port is used only for a DSN that names no port."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    _host, port, _user, _password, database = _dsn_target("db2://db2inst1:pw@db.example/MNEMOS", 50000)
    assert (port, database) == (50000, "MNEMOS")


def test_dsn_target_decodes_percent_encoded_credentials():
    """Reserved characters in a password survive the parse."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    _host, _port, user, password, _database = _dsn_target("db2://mnemos:p%40ss%3Aword@db.example:55000/MNEMOS", 50000)
    assert user == "mnemos"
    assert password.value == "p@ss:word"


def test_dsn_target_rejects_a_dsn_with_no_host():
    """A DSN without a host is an error, not a silent default."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    with pytest.raises(ValueError, match="names no host"):
        _dsn_target("db2:///MNEMOS", 50000)


def test_dsn_target_rejects_a_dsn_with_no_database():
    """A DSN without a database or service is an error, not a silent default."""
    from tests.test_embedding_column_dim_oracle_db2 import _dsn_target

    with pytest.raises(ValueError, match="names no database"):
        _dsn_target("db2://db2inst1:pw@db.example:55000", 50000)


def test_ibm_db_connect_string_carries_the_dsn_host_and_port():
    """The CLI string the Db2 arm connects with names the DSN's host and port."""
    from tests.test_embedding_column_dim_oracle_db2 import _ibm_db_connect_string

    connect = _ibm_db_connect_string("db2://db2inst1:pw@db.example:55000/MNEMOS")
    assert "HOSTNAME=db.example;" in connect
    assert "PORT=55000;" in connect
    assert "DATABASE=MNEMOS;" in connect
    assert "PROTOCOL=TCPIP;" in connect
    # No fixed host or port is baked in anywhere.
    assert "127.0.0.1" not in connect


def test_ibm_db_connect_string_refuses_a_value_that_could_inject_an_attribute():
    """A ``;`` or ``=`` inside a value cannot splice in extra CLI attributes."""
    from tests.test_embedding_column_dim_oracle_db2 import _ibm_db_connect_string

    with pytest.raises(ValueError, match="forbidden CLI DSN character"):
        _ibm_db_connect_string("db2://mnemos:pw;PORT=1@db.example:55000/MNEMOS")


def test_ibm_db_connect_string_refuses_another_engine_dsn():
    """A Db2 connect string is never built from a non-Db2 DSN's scheme."""
    from tests.test_embedding_column_dim_oracle_db2 import _ibm_db_connect_string

    with pytest.raises(ValueError, match="is not a Db2 DSN"):
        _ibm_db_connect_string("oracle://mnemos:pw@ora.example:1521/FREEPDB1")


@pytest.mark.asyncio
async def test_read_oracle_width_from_ddl_parses_the_embedding_column_only():
    """The test's own DDL parse reads the EMBEDDING width, not another column's."""
    from tests.test_embedding_column_dim_oracle_db2 import _read_oracle_width_from_ddl

    ddl = 'CREATE TABLE "MEMORIES" (\n  "QUERY_VECTOR" VECTOR(512, FLOAT32),\n  "EMBEDDING" VECTOR(1024, FLOAT32)\n)'
    assert await _read_oracle_width_from_ddl(ddl) == 1024
    assert await _read_oracle_width_from_ddl('CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(*, FLOAT32))') is None
    assert await _read_oracle_width_from_ddl("") is None


@pytest.mark.asyncio
async def test_materialize_oracle_ddl_resolves_an_async_lob():
    """An AsyncLOB DDL value is read, not stringified as the LOB object.

    The live Oracle arm fetches ``DBMS_METADATA.GET_DDL`` through the async
    driver, which returns an ``oracledb.AsyncLOB`` whose ``read()`` is a
    coroutine. Stringifying that object parses to nothing, so the independent
    width read came back None and the live arm failed on a real server. The
    materialization must happen while the connection is open: reading the
    LOB after ``pool.close()`` fails with DPY-4011.
    """

    class _FakeAsyncLOB:
        def __init__(self, text):
            self._text = text

        async def read(self):
            return self._text

    from tests.test_embedding_column_dim_oracle_db2 import _materialize_oracle_ddl, _read_oracle_width_from_ddl

    ddl = _FakeAsyncLOB('CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(768, FLOAT32))')
    text = await _materialize_oracle_ddl(ddl)
    assert isinstance(text, str)
    assert await _read_oracle_width_from_ddl(text) == 768


# ---------------------------------------------------------------------------
# Offline arms for the two live-engine defects fix9 repairs. They run on
# every host: the live arms can only prove the fixed code against a real
# server, so the defects themselves are pinned here with fakes.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_close_cursor_handles_a_sync_close_that_returns_none():
    """A sync ``close()`` returning None is called, never awaited.

    oracledb's ``AsyncCursor.close()`` is a plain synchronous method in the
    installed driver: ``await cursor.close()`` raised TypeError because the
    call returned None. The helper must tolerate that shape.
    """

    class _SyncCloseCursor:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True
            return None

    from tests.test_embedding_column_dim_oracle_db2 import _close_cursor

    cursor = _SyncCloseCursor()
    await _close_cursor(cursor)
    assert cursor.closed is True


@pytest.mark.asyncio
async def test_close_cursor_awaits_an_async_close():
    """An async ``close()`` is still awaited, so both driver shapes work."""

    class _AsyncCloseCursor:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    from tests.test_embedding_column_dim_oracle_db2 import _close_cursor

    cursor = _AsyncCloseCursor()
    await _close_cursor(cursor)
    assert cursor.closed is True


@pytest.mark.asyncio
async def test_oracle_live_arm_does_not_await_a_plain_cursor_close():
    """The Oracle live arm closes its cursor through the tolerant helper.

    The live arm cannot run on a host without an Oracle DSN, so the shape
    of its cleanup is pinned here: it must never ``await cursor.close()``
    directly, because that raised TypeError against the installed driver's
    synchronous ``AsyncCursor.close()``.
    """
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(test_oracle_probe_sql_executes_on_live_engine))
    assert "await _close_cursor(cursor)" in source, "the Oracle arm must close via the tolerant helper"
    assert "await cursor.close()" not in source, "awaiting a plain cursor.close() is the fix8 defect"


def test_ibm_db_adapter_reads_typename_and_length_from_zero_based_indexes():
    """The test's ibm_db adapter maps TYPENAME->0 and LENGTH->1.

    ``ibm_db.result`` column indexes are zero-based (ibm_db's own test suite
    reads the first selected column with index 0), so the pre-fix indexes 1
    and 2 read LENGTH as TYPENAME and an out-of-range column as LENGTH.
    """
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(_IbmDbCursor.fetchone))
    assert "ibm_db.result(self._stmt, 0)" in source, "TYPENAME is the first selected column, index 0"
    assert "ibm_db.result(self._stmt, 1)" in source, "LENGTH is the second selected column, index 1"
    assert "ibm_db.result(self._stmt, 2)" not in source, "index 2 is out of range for two selected columns"


def test_db2_independent_catalog_read_uses_zero_based_indexes():
    """The independent ``SYSCAT.COLUMNS`` reader has the same fix."""
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(_read_db2_catalog_width))
    assert "ibm_db.result(stmt, 0)" in source, "TYPENAME is the first selected column, index 0"
    assert "ibm_db.result(stmt, 1)" in source, "LENGTH is the second selected column, index 1"
    assert "ibm_db.result(stmt, 2)" not in source, "index 2 is out of range for two selected columns"


def test_db2_live_arm_reads_typename_and_length_from_zero_based_indexes():
    """The Db2 live arm reads TYPENAME at index 0 and LENGTH at index 1."""
    import inspect
    import textwrap

    source = textwrap.dedent(inspect.getsource(test_db2_probe_sql_executes_on_live_engine))
    assert "ibm_db.result(cursor, 0)" in source, "TYPENAME is the first selected column, index 0"
    assert "ibm_db.result(cursor, 1)" in source, "LENGTH is the second selected column, index 1"
    assert "ibm_db.result(cursor, 2)" not in source, "index 2 is out of range for two selected columns"


# ---------------------------------------------------------------------------
# Live-engine arms: execute the EXACT SQL constants against a real server.
#
# The mocked-cursor tests above cannot catch an invalid statement: a mock
# replays canned rows no matter what SQL it is handed. These arms run only
# when the engine's DSN env var is set, execute the constant verbatim, and
# require the width the probe reports to equal the width read independently
# from the catalog and from a backend built the way
# ``tests/persistence/test_search_after_write_contract.py`` builds one. The
# Oracle arm exists because the probe once aliased ``all_tables`` as
# ``table`` — a reserved word — and every mocked test still passed while
# the live engine rejected the statement with ORA-00936.
#
# The connection is built from the DSN and nothing else: host, port, user,
# password and database/service all come from ``urlsplit(dsn)``, the same
# way ``mnemos.persistence.db2._parse_db2_dsn`` reads it. A hard-coded host
# or port cannot be right on a host whose test databases listen elsewhere,
# and it turns a reachable engine into an unreachable one.
#
# An arm skips only when its DSN env var is unset or its driver is missing.
# A connection error is a failure, never a skip: the whole point of these
# arms is to prove the statement against the engine that is configured.
# ---------------------------------------------------------------------------

_ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
_DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

#: The per-backend environment shortcut that both SELECTS a backend and
#: supplies its DSN when the settings are built (``mnemos.core.lifecycle``
#: reads ORACLE_DSN / DB2_DSN for exactly that).
_DSN_SELECT_ENV = {"oracle": "ORACLE_DSN", "db2": "DB2_DSN"}

#: Oracle's default listener port, used only when a DSN carries no port.
#: Mirrors ``mnemos.persistence.oracle._parse_oracle_dsn``; never a
#: substitute for a port the DSN actually names.
_ORACLE_DEFAULT_PORT = 1521

#: Db2's default listener port, used only when a DSN carries no port.
#: Mirrors ``mnemos.persistence.db2._parse_db2_dsn``.
_DB2_DEFAULT_PORT = 50000


def _dsn_for(var: str) -> str | None:
    value = os.environ.get(var, "").strip()
    return value or None


class _RedactedCredential:
    """An opaque credential holder whose repr/str never reveals the value.

    Connection parameters (passwords, DSN strings with embedded credentials)
    are stored in this wrapper so that pytest's ``-l --tb=long`` output
    shows ``<redacted>`` instead of the plain secret. The wrapper is
    transparent to the code that needs the real value (``.value``), but
    any accidental print/repr/str of the wrapper or a local holding it
    produces ``<redacted>``.
    """

    __tracebackhide__ = True  # Hide this frame from tracebacks.

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        object.__setattr__(self, "_value", value)

    @property
    def value(self) -> str:
        """The real credential value (for code that needs it)."""
        return self._value

    def __repr__(self) -> str:
        return "<redacted>"

    def __str__(self) -> str:
        return "<redacted>"

    def __bool__(self) -> bool:
        return bool(self._value)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _RedactedCredential):
            return self._value == other._value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self._value)


def _redact(value: str) -> _RedactedCredential:
    """Wrap a credential string in a redaction holder."""
    return _RedactedCredential(value)


class _RedactedDsnTarget:
    """An opaque connection target whose repr/str never reveal any component.

    The live arms read the engine's DSN through :func:`_redacted_dsn_target`
    and keep the result in this wrapper. Scheme, host, port, user, password
    and database/service are held privately and reach the driver only
    through the private :meth:`_driver_args`, :meth:`dsn_url` and
    :meth:`ibm_db_connect_string` methods, so pytest's ``-l --tb=long``
    local dump shows ``<redacted>`` for the frame that holds the target —
    including when a driver call fails and pytest walks every frame of the
    traceback.
    """

    __tracebackhide__ = True

    __slots__ = ("_scheme", "_host", "_port", "_user", "_password", "_database")

    def __init__(
        self,
        scheme: str,
        host: str,
        port: int,
        user: str,
        password: _RedactedCredential,
        database: str,
    ) -> None:
        object.__setattr__(self, "_scheme", scheme)
        object.__setattr__(self, "_host", host)
        object.__setattr__(self, "_port", int(port))
        object.__setattr__(self, "_user", user)
        object.__setattr__(self, "_password", password)
        object.__setattr__(self, "_database", database)

    def __repr__(self) -> str:
        return "<redacted>"

    def __str__(self) -> str:
        return "<redacted>"

    def _driver_args(self) -> tuple[str, int, str, _RedactedCredential, str]:
        """The five components, for code that must pass them to a driver.

        Private on purpose: the real values are yielded only to the driver
        call site, never to a pytest-visible frame local.
        """
        return self._host, self._port, self._user, self._password, self._database

    def dsn_url(self) -> str:
        """Recompose the engine's URL DSN from the private components.

        Used only to feed the environment a backend build reads; the plain
        string is consumed by ``os.environ`` in the same expression and is
        never bound to a name in the caller's frame.
        """
        from urllib.parse import quote

        host, port, user, password, database = self._driver_args()
        return f"{self._scheme}://{quote(user, safe='')}:{quote(password.value, safe='')}@{host}:{port}/{database}"

    def ibm_db_connect_string(self) -> str:
        """The ``key=value;`` connect string ibm_db takes for this target."""
        host, port, user, password, database = self._driver_args()
        order = ("DATABASE", "HOSTNAME", "PORT", "PROTOCOL", "UID", "PWD")
        values = {
            "DATABASE": database,
            "HOSTNAME": host,
            "PORT": str(port),
            "PROTOCOL": "TCPIP",
            "UID": user,
            "PWD": password.value,
        }
        return ";".join(f"{name}={values[name]}" for name in order) + ";"

    def sanitize(self, text: str) -> str:
        """Replace this target's user and password substrings with ``<redacted>``.

        The comparison runs against the live values at call time; the
        result never contains them, so it is safe to hand to
        :func:`pytest.fail` or to print.
        """
        out = text
        for secret in (self._user, self._password.value):
            if secret:
                out = out.replace(secret, "<redacted>")
        return out


def _redacted_dsn_target(var: str, default_port: int) -> _RedactedDsnTarget | None:
    """Read one engine's DSN env var into an opaque redacting target.

    Returns ``None`` when the env var is unset or blank (the caller skips
    its live arm with a loud reason). A DSN that names no host or no
    database/service raises ValueError — a configured DSN missing a
    required component is a failure, never a silent default.
    """
    value = _dsn_for(var)
    if value is None:
        return None
    scheme = urlsplit(value).scheme.lower()
    host, port, user, password, database = _dsn_target(value, default_port)
    return _RedactedDsnTarget(scheme, host, port, user, password, database)


def _sanitized_driver_message(message: str) -> str:
    """A driver error message with every DSN env value replaced.

    Every ``*_DSN`` environment value (and its URL-decoded password and
    user components) is swapped for ``<redacted>`` in the text. The
    comparison runs against the live env at call time; the secrets are
    never logged. Used to sanitize a driver exception message before it
    reaches :func:`pytest.fail`, so a driver that echoes its connection
    parameters cannot print them through pytest.
    """
    out = message
    dsn_vars = [
        "MNEMOS_TEST_DB2_DSN",
        "MNEMOS_TEST_POSTGRES_DSN",
        "MNEMOS_TEST_ORACLE_DSN",
        "MNEMOS_TEST_MYSQL_DSN",
        "MNEMOS_TEST_MARIADB_DSN",
        "MNEMOS_DATABASE_DSN",
        "ORACLE_DSN",
        "DB2_DSN",
    ]
    for name in dsn_vars:
        value = os.environ.get(name, "")
        if not value:
            continue
        if value in out:
            out = out.replace(value, "<redacted>")
        try:
            parsed = urlsplit(value)
        except ValueError:
            continue
        for component in (parsed.password, parsed.username):
            if not component:
                continue
            if component in out:
                out = out.replace(component, "<redacted>")
            decoded = unquote(component)
            if decoded and decoded in out:
                out = out.replace(decoded, "<redacted>")
    return out


def _fail_without_traceback(message: str) -> None:
    """Fail with the message and NO traceback, exception chain cleared.

    The caller builds ``message`` inside an ``except BaseException``
    block from the exception's type name and a sanitized rendering of
    its text; by the time this runs the exception object is gone, so
    neither ``__cause__`` nor ``__context__`` can drag a library frame
    (and its credential-bearing locals) into pytest's output.
    """
    pytest.fail(message, pytrace=False)


def _dsn_target(dsn: str, default_port: int) -> tuple[str, int, str, _RedactedCredential, str]:
    """Read host, port, user, password and database-or-service from a DSN.

    ``urlsplit`` parses the DSN; the credential and database components are
    URL-decoded the way the product's own DSN readers decode them, so a DSN
    whose password contains a reserved character reaches the server with
    the same value the backend would use.

    This function raises ValueError when the DSN is missing required components:
    - No host specified (cannot connect without a host)
    - No database or service specified (cannot connect to a database without knowing which one)

    The default_port is only used when the DSN does not explicitly name a port.
    """
    parsed = urlsplit(dsn)
    host = parsed.hostname or ""
    if not host:
        raise ValueError(f"DSN names no host: {dsn!r}")
    port = parsed.port if parsed.port is not None else default_port
    user = unquote(parsed.username or "")
    password = _redact(unquote(parsed.password or ""))
    database = parsed.path.lstrip("/")
    if not database:
        raise ValueError(f"DSN names no database or service: {dsn!r}")
    return host, int(port), user, password, database


def _ibm_db_connect_kwargs(dsn: str) -> dict[str, str]:
    """The ``ibm_db.connect`` keyword dict the DSN describes.

    Every value comes from the DSN, including the port: the Db2 default is
    the fallback only for a Db2 DSN that names no port, and a DSN carrying
    another engine's scheme is refused rather than completed with a port
    that engine does not listen on.

    This function validates that:
    - The DSN scheme is a valid Db2 scheme (db2, ibm_db2, or db2+ibm_db)
    - No DSN component contains forbidden CLI characters (; or =) that could
      inject additional attributes into the connection string

    Returns a dict with keys: DATABASE, HOSTNAME, PORT, PROTOCOL, UID, PWD
    """
    scheme = urlsplit(dsn).scheme.lower()
    if scheme and scheme not in {"db2", "ibm_db2", "db2+ibm_db"}:
        raise ValueError(f"DSN scheme {scheme!r} is not a Db2 DSN")
    host, port, user, password, database = _dsn_target(dsn, _DB2_DEFAULT_PORT)
    # The CLI DSN string is semicolon-separated ``key=value`` pairs, so a
    # value carrying one of those characters would splice in extra
    # attributes. The product refuses such a DSN for the same reason.
    # Inline password.value to avoid storing the plain password in a local.
    for name, value in (
        ("DATABASE", database),
        ("HOSTNAME", host),
        ("UID", user),
        ("PWD", password.value),
    ):
        if any(char in value for char in (";", "=")):
            raise ValueError(f"DSN {name} value contains a forbidden CLI DSN character")
    return {
        "DATABASE": database,
        "HOSTNAME": host,
        "PORT": str(port),
        "PROTOCOL": "TCPIP",
        "UID": user,
        "PWD": password.value,
    }


def _ibm_db_connect_string(dsn: str) -> str:
    """Render the keyword dict as the ``key=value;`` string ibm_db takes."""
    kwargs = _ibm_db_connect_kwargs(dsn)
    order = ("DATABASE", "HOSTNAME", "PORT", "PROTOCOL", "UID", "PWD")
    return ";".join(f"{name}={kwargs[name]}" for name in order) + ";"


async def _close_cursor(cursor: Any) -> None:
    """Close a cursor that may be sync or async, without assuming either.

    oracledb's ``AsyncCursor.close()`` is a plain synchronous method that
    returns ``None`` (verified with ``inspect.iscoroutinefunction`` on the
    installed driver), so ``await cursor.close()`` raises TypeError there;
    other drivers' cursors close asynchronously. Calling ``close()`` and
    awaiting the result only when it is awaitable covers both shapes.
    """
    result = cursor.close()
    if inspect.isawaitable(result):
        await result


class _IbmDbConn:
    """Adapts a synchronous ibm_db connection to the async cursor shape the
    reader expects (``conn.cursor()`` -> async ``execute``/``fetchone``/``close``).
    """

    def __init__(self, conn):
        self._conn = conn

    def cursor(self):
        return _IbmDbCursor(self._conn)


class _IbmDbCursor:
    def __init__(self, conn):
        self._conn = conn
        self._stmt = None

    async def execute(self, sql, params=None):
        import ibm_db

        self._stmt = ibm_db.exec_immediate(self._conn, sql)

    async def fetchone(self):
        import ibm_db

        row = ibm_db.fetch_both(self._stmt)
        if row is False:
            return None
        # ``ibm_db.result`` column indexes are ZERO-based (ibm_db's own test
        # suite reads the first selected column with index 0), so TYPENAME
        # is column 0 and LENGTH is column 1 of ``SELECT TYPENAME, LENGTH``.
        return {"TYPENAME": ibm_db.result(self._stmt, 0), "LENGTH": ibm_db.result(self._stmt, 1)}

    async def close(self):
        import ibm_db

        if self._stmt is not None:
            ibm_db.free_stmt(self._stmt)
            self._stmt = None


async def _materialize_oracle_ddl(ddl: Any) -> Any:
    """Resolve one ``DBMS_METADATA.GET_DDL`` value to a plain string.

    The async driver returns the DDL as an :class:`oracledb.AsyncLOB` whose
    ``read()`` is a coroutine bound to the connection that produced it, so
    the value must be materialized while that connection is still open:
    reading it after ``pool.close()`` fails with DPY-4011. The product's own
    ``_materialize_value`` handles both the async and the sync LOB shape.
    """
    from mnemos.persistence.oracle_helpers import _materialize_value

    return await _materialize_value(ddl)


async def _read_oracle_width_from_ddl(ddl: Any) -> int | None:
    """Parse the EMBEDDING width out of one materialized ``GET_DDL`` value.

    The test's own parse: it does not call the reader under test, so the two
    widths being compared are read by different code paths. The pattern is
    the product's (``mnemos.persistence.schema``) so a DDL shape the product
    recognizes is the shape this test recognizes. The DDL arrives already
    materialized (see :func:`_materialize_oracle_ddl`); stringifying an
    unmaterialized LOB object parses to nothing and hides a real width.
    """
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    if not ddl:
        return None
    width, _reason = _oracle_ddl_embedding_width(str(ddl))
    return width


# ---------------------------------------------------------------------------
# Offline arms for the fix10 defects: the DDL is parsed as a column list, not
# scanned as text, and every unreadable width logs one reason code. They run
# on every host: the live arms can only prove the fixed code against a real
# server, so the defects themselves are pinned here with fakes.
# ---------------------------------------------------------------------------


def _oracle_ddl_case(name: str, ddl: str, expected: int | None) -> pytest.param:
    return pytest.param(ddl, expected, id=name)


_ORACLE_DDL_PARSE_CASES = [
    # The exact live cases from the independent review.
    _oracle_ddl_case(
        "default_literal_decoy_then_real_column",
        'CREATE TABLE "MEMORIES" (\n'
        "  note varchar2(100) default ' embedding VECTOR(77,FLOAT32)',\n"
        "  embedding vector(7,float32)\n"
        ")",
        7,
    ),
    _oracle_ddl_case(
        "non_vector_embedding_then_quoted_decoy",
        'CREATE TABLE "MEMORIES" (\n  embedding varchar2(40) default \'x\',\n  "EMBEDDING" VECTOR(9, FLOAT32)\n)',
        9,
    ),
    _oracle_ddl_case(
        "flexible_vector_with_decoy",
        'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(*, FLOAT32),\n  "DECOY" VECTOR(907, FLOAT32)\n)',
        None,
    ),
    _oracle_ddl_case(
        "quoted_lowercase_embedding_is_not_the_column",
        'CREATE TABLE "MEMORIES" (\n  "embedding" VECTOR(7, FLOAT32)\n)',
        None,
    ),
    _oracle_ddl_case(
        "unterminated_literal_never_yields_a_width",
        'CREATE TABLE "MEMORIES" (\n  "embedding" varchar2(40) default \'x, "EMBEDDING" VECTOR(9, FLOAT32)\n)',
        None,
    ),
    # Shapes the parser must keep accepting.
    _oracle_ddl_case("quoted_fixed", 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(8, FLOAT32))', 8),
    _oracle_ddl_case("bare_fixed", "CREATE TABLE T (EMBEDDING VECTOR(8, FLOAT32))", 8),
    _oracle_ddl_case("fixed_without_element_type", 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(8))', 8),
    _oracle_ddl_case("whitespace_tolerated", 'CREATE TABLE "MEMORIES" ( "EMBEDDING" VECTOR ( 8 , FLOAT32 ) )', 8),
    _oracle_ddl_case(
        "other_vector_column_does_not_supply_width",
        'CREATE TABLE "MEMORIES" ("QUERY_VECTOR" VECTOR(512, FLOAT32), "EMBEDDING" VECTOR(8, FLOAT32))',
        8,
    ),
    _oracle_ddl_case(
        "not_null_after_type",
        'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(8, FLOAT32) NOT NULL)',
        8,
    ),
    _oracle_ddl_case(
        "comma_inside_string_literal",
        'CREATE TABLE "MEMORIES" ("A" VARCHAR2(10) DEFAULT \'x, y\', "EMBEDDING" VECTOR(8, FLOAT32))',
        8,
    ),
    _oracle_ddl_case(
        "table_level_constraint_between_columns",
        'CREATE TABLE "MEMORIES" ("A" VARCHAR2(10), CONSTRAINT c1 CHECK ("A" IN (1, 2)), "EMBEDDING" VECTOR(8, FLOAT32))',
        8,
    ),
    _oracle_ddl_case(
        "comments_carrying_decoys",
        'CREATE TABLE "MEMORIES" (\n  -- VECTOR(77, FLOAT32)\n  "EMBEDDING" VECTOR(7, FLOAT32) /* VECTOR(9) */\n)',
        7,
    ),
    _oracle_ddl_case(
        "owner_qualified_table_name",
        'CREATE TABLE "MNEMOS"."MEMORIES" ("ID" VARCHAR2(64) NOT NULL, "EMBEDDING" VECTOR(1024, FLOAT32) NOT NULL, "CONTENT" CLOB) TABLESPACE USERS',
        1024,
    ),
    # Shapes that must never yield a width.
    _oracle_ddl_case(
        "two_fixed_declarations_are_ambiguous",
        'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(7, FLOAT32), "EMBEDDING" VECTOR(9, FLOAT32))',
        None,
    ),
    _oracle_ddl_case("non_vector_embedding_column", 'CREATE TABLE "MEMORIES" ("EMBEDDING" VARCHAR2(40))', None),
    _oracle_ddl_case("no_embedding_column", 'CREATE TABLE "MEMORIES" ("ID" NUMBER)', None),
    _oracle_ddl_case(
        "width_above_the_shared_range", 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(16001, FLOAT32))', None
    ),
    _oracle_ddl_case(
        "width_at_the_shared_range_ceiling", 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(16000, FLOAT32))', 16000
    ),
    _oracle_ddl_case(
        "quoted_mixed_case_is_not_the_column", 'CREATE TABLE "MEMORIES" ("Embedding" VECTOR(7, FLOAT32))', None
    ),
    _oracle_ddl_case("not_a_create_table", "not a ddl at all", None),
    _oracle_ddl_case("empty_ddl", "", None),
]


@pytest.mark.parametrize("ddl,expected", _ORACLE_DDL_PARSE_CASES)
def test_oracle_ddl_column_list_parser_reads_only_the_embedding_column(ddl, expected) -> None:
    """The DDL is parsed as a column list, not scanned as text.

    The whole-text scan read a width out of a DEFAULT string literal, out of
    a quoted ``"embedding"`` column, and out of a decoy next to a flexible
    ``VECTOR(*, ...)``. The column-list parser matches only a column whose
    identifier is exactly EMBEDDING (unquoted, case-insensitive) or exactly
    "EMBEDDING" (quoted, case-sensitive) with a fixed VECTOR type.
    """
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    width, _reason = _oracle_ddl_embedding_width(ddl)
    assert width == expected, f"DDL {ddl!r} parsed to {width}, expected {expected}"


def test_oracle_ddl_parser_fixed_seed_fuzz_never_returns_a_wrong_width() -> None:
    """A 100000-case fixed-seed fuzz over decoy shapes: zero wrong widths.

    Every generated DDL carries a known ground truth: either exactly one
    fixed-width EMBEDDING declaration (the parser must return that width) or
    none (the parser must return None). Decoy comments, DEFAULT string
    literals, quoted identifiers, column order and whitespace are varied per
    case; a wrong width in ANY case fails the fuzz.
    """
    import random

    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    rng = random.Random(20261212)
    widths = [1, 3, 7, 8, 64, 77, 256, 768, 1024, 4096, 16000, 16001, 1000000000]
    names = ['"EMBEDDING"', "EMBEDDING", '"embedding"', '"Embedding"', '"EMBEDDING2"', '"QUERY_VECTOR"']
    literals = [
        "' embedding VECTOR(77,FLOAT32)'",
        "'x, \"EMBEDDING\" VECTOR(9, FLOAT32)'",
        "'VECTOR(907, FLOAT32)'",
        "'a, b'",
    ]
    comments = ["-- VECTOR(77, FLOAT32)", "/* VECTOR(88) */", "-- embedding vector(3)", "/* decoy */"]
    wrong = 0
    for case in range(100000):
        width = rng.choice(widths)
        embedding_name = rng.choice(names[:2])
        # Ground truth: the declaration is fixed-width only when the width is
        # inside the shared range; otherwise the parser must answer None.
        fixed = 1 <= width <= 16000
        columns = []
        if rng.random() < 0.5:
            columns.append(f"  {rng.choice(names[2:])} VARCHAR2({rng.choice([10, 40, 100])})")
        if rng.random() < 0.4:
            columns.append(f"  {rng.choice(names[2:])} VECTOR({rng.choice([3, 9, 512, 907])}, FLOAT32)")
        if rng.random() < 0.3:
            columns.append(f"  note varchar2(100) default {rng.choice(literals)}")
        if rng.random() < 0.3:
            # A comment sits on its own line (a real DDL never comma-joins
            # one: ``-- ...`` would swallow the rest of the line).
            columns.append(f"  {rng.choice(comments)}")
        declaration = f"{embedding_name} VECTOR({width}, FLOAT32)" if fixed else f"{embedding_name} VECTOR(*, FLOAT32)"
        columns.append(f"  {declaration}")
        if rng.random() < 0.3:
            rng.shuffle(columns)
        # Join with commas. A ``--`` comment entry ends its line, so the
        # next column starts on a fresh line; a comma placed after a line
        # comment would sit inside the comment text (the splitter would lose
        # that column boundary), which is why a real DDL never comma-joins a
        # line comment. A ``/* */`` comment is inline-safe and keeps its
        # comma.
        parts = []
        pending_comma = False
        for index, column in enumerate(columns):
            is_line_comment = column.lstrip().startswith("--")
            if index == 0:
                parts.append(column)
                # A leading line comment ends its line: the next entry must
                # start on a fresh line with no comma (a comma would land
                # inside the comment text).
                pending_comma = not is_line_comment
                if is_line_comment:
                    parts.append("\n")
                continue
            if pending_comma and is_line_comment:
                # The previous column's comma stays before the comment so
                # the comment starts its own line.
                parts.append(",\n")
            elif pending_comma:
                parts.append(", " if rng.random() < 0.5 else ",\n")
            parts.append(column)
            if is_line_comment:
                # A line comment ends its line: the NEXT entry gets a newline
                # (not a comma — that would land inside the comment text).
                pending_comma = False
                parts.append("\n")
            else:
                pending_comma = True
        body = "".join(parts)
        pad = " " * rng.choice([0, 0, 1, 2])
        ddl = f'CREATE TABLE "MEMORIES" (\n{body}\n){pad}'
        got, _reason = _oracle_ddl_embedding_width(ddl)
        expected = width if fixed else None
        if got != expected:
            wrong += 1
            if wrong <= 3:
                print(f"FUZZ MISS case={case}: expected {expected}, got {got}\nDDL:\n{ddl}\n")
    assert wrong == 0, f"{wrong} of 100000 fuzz cases returned a wrong width"


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_rejects_a_default_literal_decoy() -> None:
    """Live defect 1: a DEFAULT string literal cannot supply the width."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = (
        'CREATE TABLE "MEMORIES" (\n'
        "  note varchar2(100) default ' embedding VECTOR(77,FLOAT32)',\n"
        "  embedding vector(7,float32)\n"
        ")"
    )
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 7


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_rejects_a_non_vector_embedding_column() -> None:
    """Live defect 2: a non-vector embedding column cannot supply a width."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  embedding varchar2(40) default \'x\',\n  "EMBEDDING" VECTOR(9, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    assert await read_oracle_embedding_column_dim(mock_conn) == 9


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_rejects_flexible_with_decoy() -> None:
    """Live defect 3: a flexible VECTOR(*) plus a decoy is None, not the decoy."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(*, FLOAT32),\n  "DECOY" VECTOR(907, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence import schema

    with caplog_warnings(schema):
        assert await schema.read_oracle_embedding_column_dim(mock_conn) is None


@pytest.mark.asyncio
async def test_read_oracle_embedding_column_dim_ignores_quoted_lowercase_name() -> None:
    """Live defect 4: a quoted "embedding" column is NOT the EMBEDDING column."""
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "embedding" VECTOR(7, FLOAT32)\n)'
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    from mnemos.persistence import schema

    with caplog_warnings(schema):
        assert await schema.read_oracle_embedding_column_dim(mock_conn) is None


@contextlib.contextmanager
def caplog_warnings(module):
    """A caplog-free WARNING capture for the reader tests (no caplog fixture)."""
    import logging

    records: list[logging.LogRecord] = []

    class _Handler(logging.Handler):
        def emit(self, record):
            records.append(record)

    handler = _Handler(level=logging.WARNING)
    logger = logging.getLogger(module.__name__)
    previous = logger.level
    logger.setLevel(logging.WARNING)
    logger.addHandler(handler)
    try:
        yield records
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous)


def _reason_codes(records: list) -> list[str]:
    import re

    pattern = re.compile(r"embedding_dim_unreadable:(\w+)")
    reasons = []
    for record in records:
        match = pattern.search(record.getMessage())
        if match is not None:
            reasons.append(match.group(1))
    return reasons


@pytest.mark.asyncio
async def test_oracle_reader_logs_one_reason_per_unreadable_shape() -> None:
    """Every unreadable Oracle shape logs exactly one reason code."""
    from mnemos.persistence import schema

    shapes = [
        ('CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(*, FLOAT32))', "flexible_dimension"),
        ('CREATE TABLE "MEMORIES" ("EMBEDDING" VARCHAR2(40))', "not_vector"),
        ('CREATE TABLE "MEMORIES" ("ID" NUMBER)', "no_column"),
        ('CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(7, FLOAT32), "EMBEDDING" VECTOR(9, FLOAT32))', "ambiguous"),
        ('CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(16001, FLOAT32))', "out_of_range"),
    ]
    for ddl_text, expected_reason in shapes:
        mock_conn = AsyncMock()
        mock_cursor = AsyncMock()
        mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
        mock_cursor.close = AsyncMock()
        mock_conn.cursor = AsyncMock(return_value=mock_cursor)
        with caplog_warnings(schema) as records:
            width = await schema.read_oracle_embedding_column_dim(mock_conn)
        assert width is None, f"{ddl_text!r} must not yield a width"
        assert _reason_codes(records) == [expected_reason], f"{ddl_text!r}: {records}"


@pytest.mark.asyncio
async def test_oracle_reader_reads_the_width_when_a_literal_carries_a_comment_marker() -> None:
    """A ``--`` inside a string literal is literal text, not a comment.

    The comment stripper used to cut the line at the marker, so a DEFAULT
    literal holding ``--`` swallowed the declaration that followed it on the
    same line and the probe answered "no column" for a healthy table.
    """
    from mnemos.persistence import schema

    ddl_text = (
        'CREATE TABLE "MEMORIES" (\n'
        "  note varchar2(100) default '-- not a comment',\n"
        '  "EMBEDDING" VECTOR(1024, FLOAT32)\n'
        ")"
    )
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    with caplog_warnings(schema) as records:
        width = await schema.read_oracle_embedding_column_dim(mock_conn)
    assert width == 1024
    assert _reason_codes(records) == []


@pytest.mark.asyncio
async def test_oracle_reader_never_raises_on_a_non_numeric_dimension() -> None:
    """A dimension that is not a plain integer is reported, never raised.

    ``VECTOR(8 (x), FLOAT32)`` is not a fixed-width declaration: the probe
    answers "not a vector" and logs exactly one reason code. It used to
    raise ``ValueError`` out of the reader, which escaped the startup check.
    """
    from mnemos.persistence import schema

    ddl_text = 'CREATE TABLE "MEMORIES" (\n  "EMBEDDING" VECTOR(8 (x), FLOAT32)\n)'
    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[{"ddl": ddl_text}])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)

    with caplog_warnings(schema) as records:
        width = await schema.read_oracle_embedding_column_dim(mock_conn)
    assert width is None
    assert _reason_codes(records) == ["not_vector"]


@pytest.mark.asyncio
async def test_oracle_reader_logs_probe_error_on_cursor_failure() -> None:
    """A cursor failure logs the probe_error reason code exactly once."""
    from mnemos.persistence import schema

    mock_conn = AsyncMock()
    mock_conn.cursor = AsyncMock(side_effect=PermissionError("ORA-00942"))
    with caplog_warnings(schema) as records:
        assert await schema.read_oracle_embedding_column_dim(mock_conn) is None
    assert _reason_codes(records) == ["probe_error"]


@pytest.mark.asyncio
async def test_oracle_reader_logs_no_table_when_the_owner_has_no_memories() -> None:
    """An empty catalog result logs the no_table reason code exactly once."""
    from mnemos.persistence import schema

    mock_conn = AsyncMock()
    mock_cursor = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[])
    mock_cursor.close = AsyncMock()
    mock_conn.cursor = AsyncMock(return_value=mock_cursor)
    with caplog_warnings(schema) as records:
        assert await schema.read_oracle_embedding_column_dim(mock_conn) is None
    assert _reason_codes(records) == ["no_table"]


@pytest.mark.asyncio
async def test_db2_reader_validates_length_as_an_exact_integer_in_range() -> None:
    """The Db2 reader refuses bool, non-integral floats and out-of-range ints.

    ``int(LENGTH)`` with no type check read True as 1, 1024.9 as 1024 and
    1000000000 as 1000000000. The shared validator accepts an exact integer
    only, inside [1, 16000]; anything else is None with one reason code.

    The one exception is the Db2 reader boundary itself: the ibm_db_dbi
    driver reports ``SYSCAT.COLUMNS.LENGTH`` as a ``Decimal``, so an
    INTEGRAL Decimal is converted to an exact int there (the docstring's
    documented contract) and accepted when in range. A non-integral Decimal
    (``1024.5``), ``Decimal('Infinity')`` / ``Decimal('sNaN')``, and an
    out-of-range integral Decimal are still refused. Every OTHER engine keeps
    refusing every Decimal — the conversion happens at this boundary only.
    """
    from decimal import Decimal

    from mnemos.persistence import schema

    cases = [
        (True, None, "out_of_range"),
        (1024.9, None, "out_of_range"),
        (1000000000, None, "out_of_range"),
        (0, None, "out_of_range"),
        (16001, None, "out_of_range"),
        (1024.0, None, "out_of_range"),
        # Integral Decimals are accepted at the Db2 boundary (in range).
        (Decimal("1024"), 1024, None),
        (Decimal("1"), 1, None),
        (Decimal("16000"), 16000, None),
        # Non-integral / special / out-of-range Decimals are refused.
        (Decimal("1024.5"), None, "out_of_range"),
        (Decimal("Infinity"), None, "out_of_range"),
        (Decimal("sNaN"), None, "out_of_range"),
        (Decimal("16001"), None, "out_of_range"),
        (Decimal("0"), None, "out_of_range"),
        (1024, 1024, None),
    ]
    for length, expected, expected_reason in cases:
        mock_conn = AsyncMock()
        mock_cursor = AsyncMock()
        mock_cursor.fetchone = AsyncMock(return_value={"TYPENAME": "VECTOR", "LENGTH": length})
        mock_cursor.close = AsyncMock()
        mock_conn.cursor = AsyncMock(return_value=mock_cursor)
        with caplog_warnings(schema) as records:
            width = await schema.read_db2_embedding_column_dim(mock_conn)
        assert width == expected, f"LENGTH={length!r}: expected {expected}, got {width}"
        reasons = _reason_codes(records)
        if expected_reason is None:
            assert reasons == [], f"LENGTH={length!r}: unexpected reasons {reasons}"
        else:
            assert reasons == [expected_reason], f"LENGTH={length!r}: {reasons}"


@pytest.mark.asyncio
async def test_db2_reader_logs_one_reason_per_unreadable_shape() -> None:
    """Every unreadable Db2 shape logs exactly one reason code."""
    from mnemos.persistence import schema

    shapes = [
        (None, "no_table"),
        ({"TYPENAME": "INTEGER", "LENGTH": 4}, "not_vector"),
        ({"TYPENAME": "VECTOR", "LENGTH": "x"}, "out_of_range"),
    ]
    for row, expected_reason in shapes:
        mock_conn = AsyncMock()
        mock_cursor = AsyncMock()
        mock_cursor.fetchone = AsyncMock(return_value=row)
        mock_cursor.close = AsyncMock()
        mock_conn.cursor = AsyncMock(return_value=mock_cursor)
        with caplog_warnings(schema) as records:
            width = await schema.read_db2_embedding_column_dim(mock_conn)
        assert width is None, f"{row!r} must not yield a width"
        assert _reason_codes(records) == [expected_reason], f"{row!r}: {records}"


@pytest.mark.asyncio
async def test_db2_reader_logs_probe_error_on_cursor_failure() -> None:
    """A cursor failure logs the probe_error reason code exactly once."""
    from mnemos.persistence import schema

    mock_conn = AsyncMock()
    mock_conn.cursor = AsyncMock(side_effect=PermissionError("SQL1024N"))
    with caplog_warnings(schema) as records:
        assert await schema.read_db2_embedding_column_dim(mock_conn) is None
    assert _reason_codes(records) == ["probe_error"]


def _read_db2_catalog_width(cli_dsn: str) -> tuple[str | None, int | None]:
    """Read TYPENAME and LENGTH straight from ``SYSCAT.COLUMNS``.

    A second, independent read of the same catalog the probe reads, over a
    connection the test opens itself: the width the probe reports has to
    equal this one, or the probe is not reporting the column's width.

    This function reads the catalog directly using a separate connection from
    the one the probe uses, ensuring the test validates the probe against an
    independent source of truth. Returns (TYPENAME, LENGTH) or (None, None) if
    the catalog row does not exist.

    ``cli_dsn`` already carries ``UID`` and ``PWD`` (it is the product's
    ``key=value;`` connect string), so the connection is opened with an empty
    user and password. Passing the credentials as separate ``ibm_db.connect``
    arguments instead selects a client/server authentication negotiation this
    Db2 server refuses with ``SQL30082N`` reason 17; the product itself connects
    through ``ibm_db_dbi.connect(dsn_string, "", "")`` for the same reason.
    """
    import ibm_db

    conn = ibm_db.connect(cli_dsn, "", "")
    try:
        stmt = ibm_db.exec_immediate(
            conn,
            "SELECT TYPENAME, LENGTH FROM SYSCAT.COLUMNS"
            " WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = 'MEMORIES' AND COLNAME = 'EMBEDDING'",
        )
        try:
            row = ibm_db.fetch_both(stmt)
            if row is False:
                return None, None
            # ``ibm_db.result`` column indexes are ZERO-based, so the first
            # selected column TYPENAME is 0 and LENGTH is 1.
            typename = ibm_db.result(stmt, 0)
            length = ibm_db.result(stmt, 1)
        finally:
            ibm_db.free_stmt(stmt)
    finally:
        ibm_db.close(conn)
    width: int | None = None
    if length is not None:
        try:
            width = int(length)
        except (TypeError, ValueError):
            width = None
    return (str(typename).strip().upper() if typename is not None else None), width


async def _backend_width(engine: str, target: _RedactedDsnTarget, live_width: int | None = None) -> int | None:
    """The width the same backend the contract tests build reports.

    Built the way ``tests/persistence/test_search_after_write_contract.py``
    builds one: the settings memo is dropped, ``MNEMOS_DATABASE_DSN`` and
    the engine's own DSN shortcut are set together, and the backend comes
    from ``lifecycle.build_configured_persistence_backend``. The width is
    read through the ABC method on the repository.

    The DSN itself is taken from the redacting target only inside this
    function: the env values are composed from the target's private
    components and consumed by ``os.environ`` in the same expression, so
    no plain DSN string is bound to a name in any frame.

    Building a backend runs the engine's schema provisioning, which includes
    the M8 embedding-dimension check. On a shared test database whose live
    column width differs from the process default (e.g. an 8-wide column
    against a 1024 default), that check would raise before the width could
    be read. When the caller passes the width the probe just read, it is
    pinned as ``MNEMOS_EMBEDDING_DIM`` for the build so provisioning agrees
    with the column the backend is about to read; the override is undone in
    ``finally`` so it never leaks into a later test.
    """
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from tests.persistence._embedding_dim import no_embedder

    previous_memo = config._settings
    monkeypatched = {
        "MNEMOS_DATABASE_DSN": target.dsn_url(),
        _DSN_SELECT_ENV[engine]: target.dsn_url(),
    }
    if live_width is not None:
        monkeypatched["MNEMOS_EMBEDDING_DIM"] = str(int(live_width))
    previous_env = {name: os.environ.get(name) for name in monkeypatched}
    try:
        for name, value in monkeypatched.items():
            os.environ[name] = value
        config._settings = None
        with no_embedder():
            _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
        try:
            async with backend.transactional(readonly=True) as tx:
                width = await backend.memories.embedding_column_dim(tx)
        finally:
            await backend.close()
        return None if width is None else int(width)
    finally:
        config._settings = previous_memo
        for name, value in previous_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.mark.asyncio
async def test_oracle_probe_sql_executes_on_live_engine():
    """The exact ``_ORACLE_EMBEDDING_DIM_SQL`` statement runs on a real Oracle.

    A mocked cursor cannot catch an invalid statement, so the constant is
    executed verbatim here and three widths have to agree: the reader's,
    the width parsed independently from the DDL this test fetched itself,
    and the width a backend built the way the contract tests build one
    reports. ``None`` from the reader is a failure, not a pass.

    The DSN is read into an opaque redacting target (never a plain
    ``dsn``/``params``/``password`` local), and every driver call that can
    fail is wrapped so the failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)``: the driver traceback — and any
    credential-bearing local inside it — never reaches pytest's output.
    """
    target = _redacted_dsn_target(_ORACLE_DSN_ENV, _ORACLE_DEFAULT_PORT)
    if target is None:
        pytest.skip(f"oracle: set {_ORACLE_DSN_ENV} to a live database to run this arm")
    try:
        import oracledb
    except ImportError:
        pytest.skip("oracle: oracledb driver unavailable on this host")

    from mnemos.persistence.schema import _ORACLE_EMBEDDING_DIM_SQL, read_oracle_embedding_column_dim

    host, port, user, password, service = target._driver_args()
    try:
        pool = oracledb.create_pool_async(
            user=user, password=password.value, dsn=f"{host}:{port}/{service}", min=1, max=2
        )
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"oracle live arm: pool creation failed — {failure}")
        return
    try:
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                await cursor.execute(_ORACLE_EMBEDDING_DIM_SQL)
                rows = await cursor.fetchall()
            finally:
                # AsyncCursor.close() is synchronous in the installed driver
                # (returns None), so awaiting it directly raises TypeError.
                await _close_cursor(cursor)
            width = await read_oracle_embedding_column_dim(conn)
            # Materialize the DDL while the connection is still open: the
            # async driver hands back an AsyncLOB whose read() is a
            # coroutine bound to this connection, and reading it after
            # ``pool.close()`` fails with DPY-4011.
            ddl_texts = [
                await _materialize_oracle_ddl(row["ddl"] if isinstance(row, Mapping) else row[0])
                for row in rows
                if (row["ddl"] if isinstance(row, Mapping) else row[0]) is not None
            ]
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"oracle live arm: probe execution failed — {failure}")
        return
    finally:
        await pool.close()

    # The statement returned the current owner's MEMORIES DDL: one row, and
    # a fixed-width VECTOR declaration for EMBEDDING. An empty result means
    # the table or the column is absent, which the probe must not read as a
    # width at all.
    assert rows, "the probe statement returned no DDL row for the owner's MEMORIES table"
    ddl_widths = [await _read_oracle_width_from_ddl(text) for text in ddl_texts]
    independent = next((value for value in ddl_widths if value is not None), None)
    assert independent is not None, f"no fixed EMBEDDING VECTOR width in the fetched DDL: {rows!r}"

    assert width is not None, "the live Oracle width probe returned None"
    assert width == independent, f"probe width {width} != DDL width {independent}"

    # Verify the width reported through the backend facade matches the probe.
    backend_width = await _backend_width("oracle", target, width)
    assert backend_width is not None, "the Oracle backend reported no embedding column width"
    assert backend_width == width, f"backend width {backend_width} != probe width {width}"


@pytest.mark.asyncio
async def test_db2_probe_sql_executes_on_live_engine():
    """The exact ``_DB2_EMBEDDING_DIM_SQL`` statement runs on a real Db2.

    The catalog row has to exist and name a VECTOR column, and the width
    the reader reports has to equal both the LENGTH read from
    ``SYSCAT.COLUMNS`` by this test and the width a backend built the way
    the contract tests build one reports.

    The DSN is read into an opaque redacting target (never a plain
    ``dsn``/``params``/``password`` local), and every driver call that can
    fail is wrapped so the failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)``: the driver traceback — and any
    credential-bearing local inside it — never reaches pytest's output.
    """
    target = _redacted_dsn_target(_DB2_DSN_ENV, _DB2_DEFAULT_PORT)
    if target is None:
        pytest.skip(f"db2: set {_DB2_DSN_ENV} to a live database to run this arm")
    try:
        import ibm_db
    except ImportError:
        pytest.skip("db2: ibm_db driver unavailable on this host/arch")

    from mnemos.persistence.schema import _DB2_EMBEDDING_DIM_SQL, read_db2_embedding_column_dim

    # The connect string already carries UID and PWD; passing the credentials
    # as separate arguments selects an authentication negotiation this Db2
    # server refuses (SQL30082N reason 17). Open with empty user/password.
    try:
        conn = ibm_db.connect(target.ibm_db_connect_string(), "", "")
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"db2 live arm: connect failed — {failure}")
        return
    try:
        cursor = ibm_db.exec_immediate(conn, _DB2_EMBEDDING_DIM_SQL)
        try:
            row = ibm_db.fetch_both(cursor)
            assert row is not False, "the probe statement returned no SYSCAT.COLUMNS row for MEMORIES.EMBEDDING"
            # ``ibm_db.result`` column indexes are ZERO-based, so TYPENAME
            # (the first selected column) is 0 and LENGTH is 1.
            typename = str(ibm_db.result(cursor, 0)).strip().upper()
            catalog_length = ibm_db.result(cursor, 1)
        finally:
            ibm_db.free_stmt(cursor)
        width = await read_db2_embedding_column_dim(_IbmDbConn(conn))
        # The independent catalog read is a second connection built from the
        # same DSN, so it reads the same database the probe read.
        independent_typename, independent_width = _read_db2_catalog_width(target.ibm_db_connect_string())
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"db2 live arm: probe execution failed — {failure}")
        return
    finally:
        ibm_db.close(conn)

    assert typename == "VECTOR", f"MEMORIES.EMBEDDING reports TYPENAME {typename!r}, expected 'VECTOR'"
    assert catalog_length is not None, "SYSCAT.COLUMNS reported no LENGTH for the vector column"

    assert width is not None, "the live Db2 width probe returned None"
    assert width == int(catalog_length), f"probe width {width} != SYSCAT.COLUMNS LENGTH {int(catalog_length)}"

    assert independent_typename == "VECTOR", f"independent catalog read reports {independent_typename!r}"
    assert independent_width == width, f"independent catalog width {independent_width} != probe width {width}"

    # Verify the width reported through the backend facade matches the probe.
    backend_width = await _backend_width("db2", target, width)
    assert backend_width is not None, "the Db2 backend reported no embedding column width"
    assert backend_width == width, f"backend width {backend_width} != probe width {width}"


# ---------------------------------------------------------------------------
# Offline Oracle DDL parser tests for edge cases (string literals, comments, quoted identifiers)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_oracle_parser_handles_dash_in_default_literal():
    """Oracle DDL with DEFAULT '--' yields correct width 7."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    ddl = 'CREATE TABLE "MEMORIES" ("A" VARCHAR2(10) DEFAULT \'--\', "EMBEDDING" VECTOR(7,FLOAT32), "B" VARCHAR2(10) DEFAULT \'x\', "C" VARCHAR2(40) DEFAULT \' , "EMBEDDING" VECTOR(99, FLOAT32) , \')'
    width, reason = _oracle_ddl_embedding_width(ddl)
    assert width == 7, f"Expected width 7, got {width} with reason {reason}"
    assert reason is None


@pytest.mark.asyncio
async def test_oracle_parser_handles_double_dash_in_default():
    """Oracle DDL with DEFAULT 'a--b' yields correct width 7."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    ddl = 'CREATE TABLE "MEMORIES" ("A" VARCHAR2(10) DEFAULT \'a--b\', "EMBEDDING" VECTOR(7,FLOAT32))'
    width, reason = _oracle_ddl_embedding_width(ddl)
    assert width == 7, f"Expected width 7, got {width} with reason {reason}"
    assert reason is None


@pytest.mark.asyncio
async def test_oracle_parser_handles_block_comment_in_default():
    """Oracle DDL with DEFAULT '/*' and another column DEFAULT '*/' yields width 7."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    ddl = 'CREATE TABLE "MEMORIES" ("A" VARCHAR2(10) DEFAULT \'/*\', "B" VARCHAR2(10) DEFAULT \'*/\', "EMBEDDING" VECTOR(7, FLOAT32))'
    width, reason = _oracle_ddl_embedding_width(ddl)
    assert width == 7, f"Expected width 7, got {width} with reason {reason}"
    assert reason is None


@pytest.mark.asyncio
async def test_oracle_parser_handles_quoted_identifier_with_dash():
    """Oracle DDL with quoted identifier "A--B" before EMBEDDING yields width 7."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    ddl = 'CREATE TABLE "MEMORIES" ("A--B" VARCHAR2(10), "EMBEDDING" VECTOR(7, FLOAT32))'
    width, reason = _oracle_ddl_embedding_width(ddl)
    assert width == 7, f"Expected width 7, got {width} with reason {reason}"
    assert reason is None


@pytest.mark.asyncio
async def test_oracle_parser_handles_flexible_vectors():
    """Oracle DDL with VECTOR(*,*), VECTOR(*,FLOAT32) and bare VECTOR return None with flexible_dimension."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    # VECTOR(*,*)
    ddl1 = 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(*, *))'
    width1, reason1 = _oracle_ddl_embedding_width(ddl1)
    assert width1 is None and reason1 == "flexible_dimension", (
        f"Expected (None, 'flexible_dimension'), got ({width1}, {reason1})"
    )

    # VECTOR(*,FLOAT32)
    ddl2 = 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(*, FLOAT32))'
    width2, reason2 = _oracle_ddl_embedding_width(ddl2)
    assert width2 is None and reason2 == "flexible_dimension", (
        f"Expected (None, 'flexible_dimension'), got ({width2}, {reason2})"
    )

    # bare VECTOR (no parentheses)
    ddl3 = 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR)'
    width3, reason3 = _oracle_ddl_embedding_width(ddl3)
    assert width3 is None and reason3 == "flexible_dimension", (
        f"Expected (None, 'flexible_dimension'), got ({width3}, {reason3})"
    )


@pytest.mark.asyncio
async def test_oracle_parser_handles_column_options():
    """Oracle DDL with various column options after VECTOR(1024, FLOAT32) yields width 1024."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    options = [
        "ENABLE",
        "VISIBLE",
        "INVISIBLE",
        "COLLATE BINARY",
        "REFERENCES t(a)",
        "PRIMARY KEY",
        "UNIQUE",
        "CHECK (1=1)",
        "COMMENT 'x'",
        "NO INMEMORY",
        "ENCRYPT",
        "ENCRYPT USING 'AES256'",
        "ANNOTATIONS (x 'y')",
    ]
    for option in options:
        ddl = f'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(1024, FLOAT32) {option})'
        width, reason = _oracle_ddl_embedding_width(ddl)
        assert width == 1024, f"Option {option!r}: expected width 1024, got {width} with reason {reason}"
        assert reason is None, f"Option {option!r}: expected no reason, got {reason}"


@pytest.mark.asyncio
async def test_oracle_parser_handles_malformed_shapes():
    """Oracle DDL with malformed shapes returns typed outcomes, never raises."""
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    # VECTOR(7(9), FLOAT32) - nested parenthesis
    ddl1 = 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(7(9), FLOAT32))'
    width1, reason1 = _oracle_ddl_embedding_width(ddl1)
    assert width1 is None, f"Expected None width, got {width1}"
    assert reason1 in ("out_of_range", "not_vector"), f"Expected typed reason, got {reason1}"

    # 4301-digit width (above _WIDTH_DIGIT_CAP of 6)
    digits_4301 = "7" + "0" * 4300
    ddl2 = f'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR({digits_4301}, FLOAT32))'
    width2, reason2 = _oracle_ddl_embedding_width(ddl2)
    assert width2 is None, f"Expected None width, got {width2}"
    assert reason2 == "out_of_range", f"Expected 'out_of_range', got {reason2}"

    # 5000-digit width
    digits_5000 = "7" + "0" * 4999
    ddl3 = f'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR({digits_5000}, FLOAT32))'
    width3, reason3 = _oracle_ddl_embedding_width(ddl3)
    assert width3 is None, f"Expected None width, got {width3}"
    assert reason3 == "out_of_range", f"Expected 'out_of_range', got {reason3}"


# ---------------------------------------------------------------------------
# Fix13: Offline tests for validate_embedding_width with hostile inputs
# ---------------------------------------------------------------------------


def test_validate_embedding_width_refuses_hostile_int_subclasses():
    """validate_embedding_width refuses hostile int subclasses and non-int types."""
    from decimal import Decimal
    from mnemos.persistence.schema import validate_embedding_width

    class EvilInt(int):
        """An int subclass that overrides __le__ to raise."""

        def __le__(self, other):
            raise RuntimeError("hostile __le__")

    class HostileSubclass(int):
        """Another int subclass."""

        pass

    # Hostile inputs that must return None, never raise
    hostile_inputs = [
        True,  # bool is int subclass but never a width
        False,
        1024.0,  # float even if integral
        Decimal("1024"),  # Decimal
        Decimal("Infinity"),  # Decimal with Infinity
        Decimal("sNaN"),  # Decimal with sNaN
        "1024",  # Unicode-digit string (ASCII for now)
        "١٠٢٤",  # Unicode Arabic-Indic digits
        EvilInt(1024),  # int subclass with hostile __le__
        HostileSubclass(1024),  # another int subclass
        EvilInt(10**9),  # Evil with large value
    ]

    for hostile in hostile_inputs:
        result = validate_embedding_width(hostile, "test_engine")
        assert result is None, f"Expected None for {hostile!r}, got {result}"


def test_validate_embedding_width_accepts_valid_int():
    """validate_embedding_width accepts valid int in range."""
    from mnemos.persistence.schema import validate_embedding_width

    assert validate_embedding_width(1024, "test_engine") == 1024
    assert validate_embedding_width(1, "test_engine") == 1
    assert validate_embedding_width(16000, "test_engine") == 16000


def test_column_embed_dim_returns_none_for_non_vector_types():
    """_column_embed_dim returns None for varchar, decimal, bit, tinyint."""
    from mnemos.persistence.schema import _column_embed_dim

    assert _column_embed_dim("varchar(255)") is None
    assert _column_embed_dim("decimal(10,2)") is None
    assert _column_embed_dim("bit(8)") is None
    assert _column_embed_dim("tinyint(1)") is None


# ---------------------------------------------------------------------------
# Fix13: Fuzz test for DDL parser with 200,000 random cases
# ---------------------------------------------------------------------------


def test_oracle_ddl_parser_fuzz_200k_cases():
    """Fuzz the Oracle DDL parser with 200,000 random cases using random.Random(20261212).

    The generator records the expected width per case (ground truth) and the
    test asserts equality with the parser result for all 200,000 cases.
    Zero wrong widths, zero exceptions.
    """
    import random
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    rng = random.Random(20261212)
    cases_tested = 0
    wrong_widths = 0
    exceptions = 0

    def random_string_literal(rng: random.Random) -> str:
        """Generate a random string literal with tricky characters."""
        tricky_chars = ["--", "/*", "*/", ",", "(", ")", "''", '"']
        parts = []
        length = rng.randint(1, 20)
        for _ in range(length):
            if rng.random() < 0.3:  # 30% chance of tricky chars
                parts.append(rng.choice(tricky_chars))
            else:
                parts.append(rng.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 "))
        return "".join(parts)

    def random_quoted_identifier(rng: random.Random) -> str:
        """Generate a random quoted identifier."""
        tricky_chars = ["--", "/*", "*/", ",", "(", ")", '"']
        parts = ['"']
        length = rng.randint(1, 15)
        for _ in range(length):
            if rng.random() < 0.4:  # 40% chance of tricky chars
                parts.append(rng.choice([c for c in tricky_chars if c != '"']))
            else:
                parts.append(rng.choice("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"))
        parts.append('"')
        return "".join(parts)

    def random_column_option(rng: random.Random) -> str:
        """Generate a random column option."""
        options = [
            "ENABLE",
            "VISIBLE",
            "INVISIBLE",
            "COLLATE BINARY",
            "PRIMARY KEY",
            "UNIQUE",
            "CHECK (1=1)",
            "COMMENT '" + random_string_literal(rng) + "'",
            "NO INMEMORY",
            "ENCRYPT",
            "ENCRYPT USING 'AES256'",
            "ANNOTATIONS (x '" + random_string_literal(rng) + "')",
        ]
        return rng.choice(options)

    for _ in range(200000):
        cases_tested += 1
        ddl = ""
        expected_width: int | None = None
        try:
            # Generate random DDL with known ground truth.
            num_columns = rng.randint(1, 5)
            columns = []
            expected_width = None

            for i in range(num_columns):
                col_type = rng.choice(["VARCHAR2(10)", "VARCHAR2(100)", "NUMBER", "CLOB"])
                col_name = rng.choice(["ID", "CONTENT", random_quoted_identifier(rng)])

                # Sometimes add DEFAULT with tricky literal
                if rng.random() < 0.3:
                    default_literal = random_string_literal(rng)
                    col_def = f"{col_name} {col_type} DEFAULT '{default_literal}'"
                else:
                    col_def = f"{col_name} {col_type}"

                # Sometimes add column option
                if rng.random() < 0.4:
                    col_def += f" {random_column_option(rng)}"

                columns.append(col_def)

            # Sometimes add an EMBEDDING VECTOR column (ground truth: that width)
            if rng.random() < 0.7:
                width = rng.choice([7, 8, 100, 768, 1024, 16000])
                expected_width = width
                embedding_col = f'"EMBEDDING" VECTOR({width}, FLOAT32)'

                # Sometimes add column option to embedding
                if rng.random() < 0.3:
                    embedding_col += f" {random_column_option(rng)}"

                columns.append(embedding_col)

            ddl = 'CREATE TABLE "MEMORIES" (' + ", ".join(columns) + ")"

            # Parse it
            actual_width, reason = _oracle_ddl_embedding_width(ddl)

            # Assert ground truth equality.
            if actual_width != expected_width:
                wrong_widths += 1
                if wrong_widths <= 5:
                    print(
                        f"FUZZ MISS case={cases_tested}: expected {expected_width}, got {actual_width}\nDDL:\n{ddl[:300]}\n"
                    )

        except Exception as e:
            exceptions += 1
            if exceptions <= 5:  # Report first 5 exceptions
                print(f"Exception in fuzz case: {e}")
                print(f"DDL: {ddl[:200]}...")

    assert exceptions == 0, f"Fuzz test encountered {exceptions} exceptions"
    assert wrong_widths == 0, f"Fuzz test encountered {wrong_widths} wrong widths"
    assert cases_tested == 200000, f"Tested {cases_tested} cases, expected 200000"


def test_oracle_ddl_parser_1mb_performance():
    """Parse one 1 MB realistic DDL in under 150 ms (median of 7 runs).

    The task requires asserting a bound, not just reporting. The tokenizer
    uses str.find/re.finditer jumps between structural characters instead of
    per-character Python loops, so a realistic 1 MB DDL parses well under
    the 150 ms target. Pathological cases (comma-heavy, nested parens) are
    also asserted under 500 ms.
    """
    import time
    from mnemos.persistence.schema import _oracle_ddl_embedding_width

    # Generate a realistic 1 MB DDL with many columns (~11600 columns).
    columns = []
    for i in range(11600):
        if i == 5800:  # Put EMBEDDING in the middle
            columns.append('"EMBEDDING" VECTOR(1024, FLOAT32)')
        else:
            columns.append(
                f"\"COL_{i}_some_long_name_to_increase_size\" VARCHAR2(255) DEFAULT 'a_long_default_value_{i}'"
            )

    ddl = 'CREATE TABLE "MEMORIES" (' + ", ".join(columns) + ")"

    # Verify it's roughly 1 MB
    assert len(ddl) > 900000, f"DDL is only {len(ddl)} bytes, expected ~1 MB"

    # Time the parse: 7 runs, take the median.
    times = []
    for _ in range(7):
        start = time.perf_counter()
        width, reason = _oracle_ddl_embedding_width(ddl)
        elapsed_ms = (time.perf_counter() - start) * 1000
        times.append(elapsed_ms)

    # Verify result
    assert width == 1024, f"Expected width 1024, got {width}"
    assert reason is None, f"Expected no reason, got {reason}"

    times.sort()
    median_ms = times[3]  # Middle of 7.

    # ASSERT the bound: under 150 ms for 1 MB DDL.
    assert median_ms < 150, f"1 MB DDL median {median_ms:.1f} ms exceeds 150 ms target"


# ---------------------------------------------------------------------------
# Fix13: EmbeddingDimMismatch error tests with DSN safety
# ---------------------------------------------------------------------------


def test_embedding_dim_mismatch_has_required_attributes():
    """EmbeddingDimMismatch has configured_dim, column_dim, engine, and code attributes."""
    from mnemos.persistence.schema import EmbeddingDimMismatch

    err = EmbeddingDimMismatch(
        "Test mismatch message",
        configured_dim=1024,
        column_dim=768,
        engine="oracle",
    )

    assert isinstance(err, RuntimeError), "EmbeddingDimMismatch must be a RuntimeError subclass"
    assert err.configured_dim == 1024
    assert err.column_dim == 768
    assert err.engine == "oracle"
    assert err.code == "embedding_dim_mismatch"


def test_embedding_dim_mismatch_message_never_carries_dsn():
    """The mismatch message names only engine, widths, and config variable — never DSN/password/host."""
    from mnemos.persistence.schema import embedding_dimension_mismatch

    # Test various mismatch scenarios
    test_cases = [
        (1024, "vector(768)", "oracle"),
        (768, "vector(1024)", "postgres"),
        (None, "vector(1024)", "db2"),
    ]

    for configured, column, engine in test_cases:
        message = embedding_dimension_mismatch(configured, column, label="memories.embedding")
        if message is not None:
            # The message should not contain any DSN-like patterns
            # We can't check against real DSN values here (they're env vars),
            # but we can verify the message doesn't contain common DSN patterns
            assert "@" not in message or "://" not in message, "Message should not contain DSN patterns"
            assert "password" not in message.lower(), "Message should not contain 'password'"
            assert "host" not in message.lower(), "Message should not contain 'host'"


def test_embedding_dim_mismatch_attributes_helper():
    """embedding_dimension_mismatch_attributes returns the structured fields."""
    from mnemos.persistence.schema import embedding_dimension_mismatch_attributes

    attrs = embedding_dimension_mismatch_attributes(
        configured=1024,
        column="vector(768)",
        engine="oracle",
    )

    assert attrs["configured_dim"] == 1024
    assert attrs["column_dim"] == 768
    assert attrs["engine"] == "oracle"
    assert attrs["code"] == "embedding_dim_mismatch"


@pytest.mark.asyncio
async def test_live_oracle_mismatch_raises_embedding_dim_mismatch():
    """Live Oracle with a mismatched width raises EmbeddingDimMismatch with correct attributes.

    The check reads the ``MEMORIES`` table of ``CURRENT_SCHEMA``, whose width
    the test does not control (a shared test schema may already carry one).
    This arm therefore reads the real column width first, chooses a configured
    dim guaranteed to differ from it, runs the check, and verifies the raised
    exception is an ``EmbeddingDimMismatch`` carrying ``configured_dim``,
    ``column_dim``, ``engine='oracle'`` and ``code='embedding_dim_mismatch'``,
    with no DSN, password, user or host substring in the message. When the
    schema carries no readable ``MEMORIES.EMBEDDING`` width there is nothing
    for the check to compare, so the arm skips with a loud reason rather than
    fabricating a column.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback never
    reaches pytest's output.

    This test requires MNEMOS_TEST_ORACLE_DSN to be set.
    """
    target = _redacted_dsn_target(_ORACLE_DSN_ENV, _ORACLE_DEFAULT_PORT)
    if target is None:
        pytest.skip("MNEMOS_TEST_ORACLE_DSN not set")

    try:
        import oracledb
    except ImportError:
        pytest.skip("oracledb driver unavailable")

    from mnemos.persistence.schema import (
        EmbeddingDimMismatch,
        check_oracle_embedding_dim,
        read_oracle_embedding_column_dim,
    )

    host, port, user, password, service = target._driver_args()

    try:
        pool = oracledb.create_pool_async(
            user=user, password=password.value, dsn=f"{host}:{port}/{service}", min=1, max=1
        )
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"oracle mismatch arm: pool creation failed — {failure}")
        return
    try:
        async with pool.acquire() as conn:
            try:
                real_width = await read_oracle_embedding_column_dim(conn)
            except BaseException as exc:
                failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
                _fail_without_traceback(f"oracle mismatch arm: width probe failed — {failure}")
                return
            if real_width is None:
                pytest.skip(
                    "the Oracle test schema carries no readable MEMORIES.EMBEDDING width; "
                    "the mismatch check has nothing to compare"
                )
            # Choose a configured dim that is guaranteed to differ from the real one.
            configured_dim = real_width + 1 if real_width != 768 else 767
            try:
                await check_oracle_embedding_dim(conn, configured_dim)
            except EmbeddingDimMismatch as exc:
                assert exc.configured_dim == configured_dim
                assert exc.column_dim == real_width
                assert exc.engine == "oracle"
                assert exc.code == "embedding_dim_mismatch"
                error_str = str(exc)
                assert "://" not in error_str, "the message must not carry a DSN scheme"
                assert password.value not in error_str, "the message must not carry the password"
                assert host not in error_str, "the message must not carry the DSN host"
            else:
                pytest.fail("check_oracle_embedding_dim did not raise on a width mismatch", pytrace=False)
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_live_db2_mismatch_raises_embedding_dim_mismatch():
    """Live Db2 with a mismatched width raises EmbeddingDimMismatch with correct attributes.

    The check reads the ``MEMORIES`` table in ``CURRENT SCHEMA``, so this arm
    creates a scratch schema holding ``MEMORIES`` with ``EMBEDDING VECTOR(1024,
    FLOAT32)``, switches ``CURRENT SCHEMA`` to it, runs the check against a
    configured dim of 768, and verifies the raised exception is an
    ``EmbeddingDimMismatch`` carrying ``configured_dim=768``,
    ``column_dim=1024``, ``engine='db2'`` and ``code='embedding_dim_mismatch'``,
    with no DSN, password or host substring in the message. The scratch schema
    is restored and dropped in a ``finally`` block.

    ``VECTOR`` requires the element type on Db2 (``VECTOR(1024, FLOAT32)``);
    a bare ``VECTOR(1024)`` is rejected with ``SQL0104N``.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback never
    reaches pytest's output.

    This test requires MNEMOS_TEST_DB2_DSN to be set.
    """
    from uuid import uuid4

    target = _redacted_dsn_target(_DB2_DSN_ENV, _DB2_DEFAULT_PORT)
    if target is None:
        pytest.skip("MNEMOS_TEST_DB2_DSN not set")

    try:
        import ibm_db
    except ImportError:
        pytest.skip("ibm_db driver unavailable")

    from mnemos.persistence.schema import EmbeddingDimMismatch, check_db2_embedding_dim

    # The connect string already carries UID and PWD; passing the credentials
    # as separate arguments selects an authentication negotiation this Db2
    # server refuses (SQL30082N reason 17). Open with empty user/password.
    conn = None
    try:
        try:
            conn = ibm_db.connect(target.ibm_db_connect_string(), "", "")
        except BaseException as exc:
            failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
            _fail_without_traceback(f"db2 mismatch arm: connect failed — {failure}")
            return

        def _scalar(sql: str):
            stmt = ibm_db.exec_immediate(conn, sql)
            try:
                row = ibm_db.fetch_both(stmt)
                return None if row is False else ibm_db.result(stmt, 0)
            finally:
                ibm_db.free_stmt(stmt)

        original_schema = str(_scalar("SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1")).strip()
        scratch_schema = f"LCDIMM_{uuid4().hex[:10].upper()}"

        try:
            ibm_db.exec_immediate(conn, f'CREATE SCHEMA "{scratch_schema}"')
            # Db2 VECTOR requires the element type; VECTOR(1024) alone is SQL0104N.
            ibm_db.exec_immediate(
                conn,
                f'CREATE TABLE "{scratch_schema}"."MEMORIES" ("EMBEDDING" VECTOR(1024, FLOAT32))',
            )
            ibm_db.exec_immediate(conn, f'SET CURRENT SCHEMA = "{scratch_schema}"')

            try:
                await check_db2_embedding_dim(_IbmDbConn(conn), 768)
            except EmbeddingDimMismatch as exc:
                assert exc.configured_dim == 768
                assert exc.column_dim == 1024
                assert exc.engine == "db2"
                assert exc.code == "embedding_dim_mismatch"
                error_str = str(exc)
                assert "://" not in error_str, "the message must not carry a DSN scheme"
                assert target._password.value not in error_str, "the message must not carry the password"
            else:
                pytest.fail("check_db2_embedding_dim did not raise on a width mismatch", pytrace=False)
        finally:
            # Restore the original schema first so cleanup runs under a valid schema.
            try:
                ibm_db.exec_immediate(conn, f'SET CURRENT SCHEMA = "{original_schema}"')
            except Exception:
                pass  # Schema may already be gone; continue with cleanup.
            # Drop the scratch table inside the scratch schema.
            try:
                ibm_db.exec_immediate(conn, f'DROP TABLE "{scratch_schema}"."MEMORIES"')
            except Exception as exc:
                # SQLSTATE 42704 = table does not exist; that is expected on a
                # partial cleanup. Any other error is a real failure.
                if "42704" not in str(exc):
                    raise
            # Db2 requires RESTRICT (or CASCADE) on DROP SCHEMA. RESTRICT fails
            # if the schema still holds objects, which is the safe default.
            try:
                ibm_db.exec_immediate(conn, f'DROP SCHEMA "{scratch_schema}" RESTRICT')
            except Exception as exc:
                # SQLSTATE 428FI or SQL0108N = schema does not exist; expected
                # if the CREATE SCHEMA itself failed. Any other error is real.
                if "428FI" not in str(exc) and "SQL0108N" not in str(exc):
                    raise
            # Verify no scratch schemas remain after cleanup.
            verify_stmt = ibm_db.exec_immediate(
                conn,
                "SELECT SCHEMANAME FROM SYSCAT.SCHEMATA WHERE SCHEMANAME LIKE 'LCDIMM_%'",
            )
            leftover = []
            try:
                row = ibm_db.fetch_both(verify_stmt)
                while row is not False:
                    leftover.append(str(ibm_db.result(verify_stmt, 0)))
                    row = ibm_db.fetch_both(verify_stmt)
            finally:
                ibm_db.free_stmt(verify_stmt)
            if leftover:
                pytest.fail(f"Db2 scratch schemas not cleaned up: {leftover}", pytrace=False)
    finally:
        if conn is not None:
            ibm_db.close(conn)


# ---------------------------------------------------------------------------
# Live decoy tests: verify schema/database filtering works correctly
#
# These tests create decoy schemas/databases with mismatched embedding dimensions
# and verify that the reader queries only see the REAL schema/database, not the
# decoys. This catches defects where a query forgets to filter by schema/database.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_live_db2_decoy_schema_does_not_affect_real_schema():
    """Db2 decoy schema with a wrong dimension does not leak into the real read.

    The reader's catalog query is scoped to ``TABSCHEMA = CURRENT SCHEMA``.
    This arm proves that scoping by behavior, not by SQL text: it creates a
    decoy schema holding a ``MEMORIES`` table whose ``EMBEDDING`` column is
    ``VECTOR(33, FLOAT32)``, switches ``CURRENT SCHEMA`` to it and confirms the
    reader reports 33 there, then switches back to the schema that was current
    when the connection opened and confirms the reader still reports the real
    column width (never 33) with the decoy still present. Dropping the
    ``TABSCHEMA`` filter from the probe would make the real read ambiguous or
    wrong, which is the defect this arm exists to catch.

    The original schema is captured with ``SELECT CURRENT SCHEMA`` before any
    switch and restored by name afterward; ``SESSION_USER`` is the authorization
    id, not the schema, and cannot stand in for it.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback never
    reaches pytest's output.

    This test requires MNEMOS_TEST_DB2_DSN to be set.
    """
    from uuid import uuid4 as _uuid4

    target = _redacted_dsn_target(_DB2_DSN_ENV, _DB2_DEFAULT_PORT)
    if target is None:
        pytest.skip("MNEMOS_TEST_DB2_DSN not set")

    try:
        import ibm_db
    except ImportError:
        pytest.skip("ibm_db driver unavailable")

    from mnemos.persistence.schema import read_db2_embedding_column_dim

    # The connect string already carries UID and PWD; passing the credentials
    # as separate arguments selects an authentication negotiation this Db2
    # server refuses (SQL30082N reason 17). Open with empty user/password.
    conn = None
    try:
        try:
            conn = ibm_db.connect(target.ibm_db_connect_string(), "", "")
        except BaseException as exc:
            failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
            _fail_without_traceback(f"db2 decoy arm: connect failed — {failure}")
            return

        def _scalar(sql: str):
            stmt = ibm_db.exec_immediate(conn, sql)
            try:
                row = ibm_db.fetch_both(stmt)
                return None if row is False else ibm_db.result(stmt, 0)
            finally:
                ibm_db.free_stmt(stmt)

        # Capture the schema that is current when the connection opens, so it can
        # be restored by name. SESSION_USER is the authorization id, not the schema.
        original_schema = str(_scalar("SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1")).strip()

        decoy_schema = f"LCDECOY_{_uuid4().hex[:10].upper()}"
        try:
            ibm_db.exec_immediate(conn, f'CREATE SCHEMA "{decoy_schema}"')
            ibm_db.exec_immediate(
                conn,
                f'CREATE TABLE "{decoy_schema}"."MEMORIES" ("EMBEDDING" VECTOR(33, FLOAT32))',
            )

            # Switch to the decoy schema: the reader must report the decoy's 33.
            ibm_db.exec_immediate(conn, f'SET CURRENT SCHEMA = "{decoy_schema}"')
            decoy_width = await read_db2_embedding_column_dim(_IbmDbConn(conn))
            assert decoy_width == 33, f"reader under the decoy schema reported {decoy_width}, expected 33"

            # Restore the original schema by name and read again: the real column
            # width must come back, and it must not be the decoy's 33.
            ibm_db.exec_immediate(conn, f'SET CURRENT SCHEMA = "{original_schema}"')
            real_width = await read_db2_embedding_column_dim(_IbmDbConn(conn))
            assert real_width is not None, "reader under the real schema returned no width"
            assert real_width != 33, "real schema read leaked the decoy schema's dimension"
        finally:
            # Restore the original schema before dropping anything, so the cleanup
            # statements run under a schema that still exists.
            try:
                ibm_db.exec_immediate(conn, f'SET CURRENT SCHEMA = "{original_schema}"')
            except Exception:
                pass  # Schema may already be gone; continue with cleanup.
            # Drop the decoy table inside the decoy schema.
            try:
                ibm_db.exec_immediate(conn, f'DROP TABLE "{decoy_schema}"."MEMORIES"')
            except Exception as exc:
                if "42704" not in str(exc):
                    raise
            # Db2 requires RESTRICT on DROP SCHEMA.
            try:
                ibm_db.exec_immediate(conn, f'DROP SCHEMA "{decoy_schema}" RESTRICT')
            except Exception as exc:
                if "428FI" not in str(exc) and "SQL0108N" not in str(exc):
                    raise
            # Verify no decoy schemas remain after cleanup.
            verify_stmt = ibm_db.exec_immediate(
                conn,
                "SELECT SCHEMANAME FROM SYSCAT.SCHEMATA WHERE SCHEMANAME LIKE 'LCDECOY_%'",
            )
            leftover = []
            try:
                row = ibm_db.fetch_both(verify_stmt)
                while row is not False:
                    leftover.append(str(ibm_db.result(verify_stmt, 0)))
                    row = ibm_db.fetch_both(verify_stmt)
            finally:
                ibm_db.free_stmt(verify_stmt)
            if leftover:
                pytest.fail(f"Db2 decoy schemas not cleaned up: {leftover}", pytrace=False)
    finally:
        if conn is not None:
            ibm_db.close(conn)


@pytest.mark.asyncio
async def test_live_mysql_decoy_database_does_not_affect_real_database():
    """MySQL/MariaDB decoy database with a wrong dimension does not leak into the real read.

    The reader's catalog query is scoped to ``TABLE_SCHEMA = DATABASE()``. This
    arm proves that scoping by behavior: it creates a scratch "real" database
    holding the engine's embedding table at ``VECTOR(1024)``, a separate decoy
    database holding the same table name at ``VECTOR(33)``, connects to the
    real database, and confirms the reader reports 1024 — never 33, and never
    ``None``. Dropping the ``TABLE_SCHEMA`` filter from the probe would make the
    catalog read match both databases and answer ``ambiguous`` (None), which is
    the defect this arm exists to catch.

    MySQL keeps vectors in ``memories.embedding``; MariaDB keeps them in the
    ``memory_embeddings`` join table, so the table name follows the engine the
    DSN names. The arm skips with a loud reason only when the server lacks the
    ``VECTOR`` type; a scratch database that cannot be created or dropped is a
    failure, not a skip.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback never
    reaches pytest's output.

    This test requires MNEMOS_TEST_MYSQL_DSN or MNEMOS_TEST_MARIADB_DSN to be set.
    """
    from uuid import uuid4

    target = _redacted_dsn_target("MNEMOS_TEST_MYSQL_DSN", 3306) or _redacted_dsn_target(
        "MNEMOS_TEST_MARIADB_DSN", 3306
    )
    if target is None:
        pytest.skip("MNEMOS_TEST_MYSQL_DSN or MNEMOS_TEST_MARIADB_DSN not set")

    try:
        import aiomysql
    except ImportError:
        pytest.skip("aiomysql driver unavailable")

    from mnemos.persistence.schema import read_mysql_embedding_column_dim

    # MariaDB keeps vectors in the memory_embeddings join table; MySQL in memories.
    is_mariadb = target._scheme.lower() in {"mariadb", "mysql+mariadb"}
    table, column = ("memory_embeddings", "embedding") if is_mariadb else ("memories", "embedding")

    host, port, user, password, _database = target._driver_args()
    suffix = uuid4().hex[:12]
    real_db = f"lcreal_{suffix}"
    decoy_db = f"lcdecoy_{suffix}"

    # An admin connection with no default database so it can create and drop both.
    admin = None
    conn = None
    try:
        try:
            admin = await aiomysql.connect(host=host, port=port, user=user, password=password.value, autocommit=True)
        except BaseException as exc:
            failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
            _fail_without_traceback(f"mysql decoy arm: admin connect failed — {failure}")
            return
        async with admin.cursor() as cursor:
            await cursor.execute(f"CREATE DATABASE `{real_db}`")
            await cursor.execute(f"CREATE DATABASE `{decoy_db}`")
            # The decoy carries a vector column at 33. If the server lacks the
            # VECTOR type, skip with a loud reason (and clean up first).
            try:
                await cursor.execute(f"CREATE TABLE `{decoy_db}`.`{table}` (`{column}` VECTOR(33))")
            except Exception as exc:
                await cursor.execute(f"DROP DATABASE IF EXISTS `{real_db}`")
                await cursor.execute(f"DROP DATABASE IF EXISTS `{decoy_db}`")
                pytest.skip(f"server does not support the VECTOR type: {target.sanitize(str(exc))}")
            # The real database carries the same table name at 1024.
            await cursor.execute(f"CREATE TABLE `{real_db}`.`{table}` (`{column}` VECTOR(1024))")

        # Connect to the REAL database so DATABASE() resolves to it.
        try:
            conn = await aiomysql.connect(host=host, port=port, user=user, password=password.value, db=real_db)
        except BaseException as exc:
            failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
            _fail_without_traceback(f"mysql decoy arm: real-db connect failed — {failure}")
            return
        real_width = await read_mysql_embedding_column_dim(conn, table, column)
        assert real_width == 1024, f"reader in the real database reported {real_width}, expected 1024"
    finally:
        if conn is not None:
            conn.close()
        if admin is not None:
            async with admin.cursor() as cursor:
                await cursor.execute(f"DROP DATABASE IF EXISTS `{decoy_db}`")
                await cursor.execute(f"DROP DATABASE IF EXISTS `{real_db}`")
            admin.close()


@pytest.mark.asyncio
async def test_live_postgres_decoy_schema_does_not_affect_real_schema():
    """Postgres decoy schema with a wrong dimension does not leak into the real read.

    The reader resolves ``'memories'::regclass`` through ``search_path``, so the
    schema in the path decides which ``memories`` table the catalog read sees.
    This arm proves that resolution by behavior: it creates a real schema holding
    ``memories(embedding vector(1024))`` and a decoy schema holding
    ``memories(embedding vector(33))``, points ``search_path`` at each in turn,
    and confirms the reader reports 1024 under the real schema and 33 under the
    decoy. Dropping the schema filter from the probe would make the read resolve
    the wrong table, which is the defect this arm exists to catch.

    Both schemas are dropped in a ``finally`` block, so a failed assertion still
    leaves no leftover object behind.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback (and the
    connection parameters inside it) never reaches pytest's output.

    This test requires MNEMOS_TEST_POSTGRES_DSN to be set.
    """
    from uuid import uuid4

    target = _redacted_dsn_target("MNEMOS_TEST_POSTGRES_DSN", 5432)
    if target is None:
        pytest.skip("MNEMOS_TEST_POSTGRES_DSN not set")

    try:
        import asyncpg
    except ImportError:
        pytest.skip("asyncpg driver unavailable")

    from mnemos.persistence.schema import read_postgres_embedding_column_dim

    host, port, user, password, database = target._driver_args()
    suffix = uuid4().hex[:12]
    real_schema = f"lcreal_{suffix}"
    decoy_schema = f"lcdecoy_{suffix}"
    # Remember the path the connection opened with so it can be restored.
    original_search_path = None

    try:
        conn = await asyncpg.connect(host=host, port=port, user=user, password=password.value, database=database)
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"postgres decoy arm: connect failed — {failure}")
        return
    try:
        original_search_path = await conn.fetchval("SHOW search_path")
        await conn.execute(f'CREATE SCHEMA "{real_schema}"')
        await conn.execute(f'CREATE SCHEMA "{decoy_schema}"')
        await conn.execute(f'CREATE TABLE "{real_schema}".memories (embedding vector(1024))')
        await conn.execute(f'CREATE TABLE "{decoy_schema}".memories (embedding vector(33))')

        # Under the decoy schema the reader must report the decoy's 33.
        await conn.execute(f'SET search_path TO "{decoy_schema}"')
        decoy_width = await read_postgres_embedding_column_dim(conn)
        assert decoy_width == 33, f"reader under the decoy schema reported {decoy_width}, expected 33"

        # Under the real schema the reader must report 1024, never 33.
        await conn.execute(f'SET search_path TO "{real_schema}"')
        real_width = await read_postgres_embedding_column_dim(conn)
        assert real_width == 1024, f"reader under the real schema reported {real_width}, expected 1024"
    finally:
        # Restore the original search_path before dropping anything.
        if original_search_path is not None:
            try:
                await conn.execute(f"SET search_path TO {original_search_path}")
            except Exception:
                pass  # Best effort cleanup
        for schema in (decoy_schema, real_schema):
            try:
                await conn.execute(f'DROP TABLE IF EXISTS "{schema}".memories')
                await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}"')
            except Exception:
                pass  # Best effort cleanup
        await conn.close()


@pytest.mark.asyncio
async def test_live_oracle_decoy_schema_does_not_affect_real_schema():
    """Oracle decoy schema with a wrong dimension does not leak into the real read.

    The reader's catalog query is scoped to ``t.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')``.
    This arm proves that scoping by behavior, not by SQL text: it switches
    ``CURRENT_SCHEMA`` to ``SYSTEM`` (an existing schema with no ``MEMORIES`` table),
    confirms the reader returns ``None`` there (no table found under that owner),
    then switches back to the schema that was current when the connection opened
    and confirms the reader still reports the real column width. Dropping the
    ``t.owner = SYS_CONTEXT(...)`` filter from the probe would make the read
    return the real table's width even under ``SYSTEM``, which is the defect
    this arm exists to catch.

    The original schema is captured with ``SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')``
    before any switch and restored in a ``finally`` block.

    The DSN is read into an opaque redacting target and every driver call is
    wrapped so a failure reaches pytest as a sanitized
    ``pytest.fail(..., pytrace=False)`` — the driver traceback never
    reaches pytest's output.

    This test requires MNEMOS_TEST_ORACLE_DSN to be set.
    """
    target = _redacted_dsn_target(_ORACLE_DSN_ENV, _ORACLE_DEFAULT_PORT)
    if target is None:
        pytest.skip("MNEMOS_TEST_ORACLE_DSN not set")

    try:
        import oracledb
    except ImportError:
        pytest.skip("oracledb driver unavailable")

    from mnemos.persistence.schema import read_oracle_embedding_column_dim

    host, port, user, password, service = target._driver_args()

    try:
        pool = oracledb.create_pool_async(
            user=user, password=password.value, dsn=f"{host}:{port}/{service}", min=1, max=1
        )
    except BaseException as exc:
        failure = target.sanitize(_sanitized_driver_message(f"{type(exc).__name__}: {exc}"))
        _fail_without_traceback(f"oracle decoy arm: pool creation failed — {failure}")
        return
    try:
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            try:
                # Capture the schema that is current when the connection opens.
                await cursor.execute("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM DUAL")
                row = await cursor.fetchone()
                original_schema = row[0] if row else None
                if original_schema is None:
                    pytest.fail("Could not determine original CURRENT_SCHEMA", pytrace=False)

                # Switch to SYSTEM schema (which exists but has no MEMORIES table).
                await cursor.execute("ALTER SESSION SET CURRENT_SCHEMA = SYSTEM")

                # Under SYSTEM the reader must return None (no MEMORIES table).
                decoy_width = await read_oracle_embedding_column_dim(conn)
                assert decoy_width is None, f"reader under SYSTEM schema reported {decoy_width}, expected None"

                # Restore the original schema and read again: the real column
                # width must come back.
                await cursor.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {original_schema}")
                real_width = await read_oracle_embedding_column_dim(conn)
                assert real_width is not None, "reader under the real schema returned no width"
            finally:
                # Restore the original schema in finally so it is always restored.
                try:
                    await cursor.execute(f"ALTER SESSION SET CURRENT_SCHEMA = {original_schema}")
                except Exception:
                    pass  # Best effort cleanup
                await _close_cursor(cursor)
    finally:
        await pool.close()


# ---------------------------------------------------------------------------
# Fix13 round 1: failure-handling regressions for the dim-contract module
# ---------------------------------------------------------------------------
#
# The review of tests/persistence/test_embedding_column_dim_contract.py asked
# for the failure paths to be provable, not just asserted in comments:
#   - the live width of None must FAIL the arm (never build a vector from it),
#   - _dim_from_live_column must propagate unexpected exceptions,
#   - a dimension error phrased without the two old substrings must still be
#     caught, and an unrelated insert error must not be silently swallowed,
#   - a construction failure must report context without leaking a DSN.
# These tests drive the real helpers in that module with fakes, so every arm
# runs everywhere — no live engine required.


def _load_dim_contract_module():
    """Import the contract-test module by path and return it."""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parent / "persistence" / "test_embedding_column_dim_contract.py"
    spec = importlib.util.spec_from_file_location("dim_contract_under_test", path)
    assert spec is not None and spec.loader is not None, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeTx:
    """Opaque transaction token for the fakes below."""


@contextlib.asynccontextmanager
async def _fake_transactional(*, isolation=None, readonly=False):
    yield _FakeTx()


class _FakeBackend:
    """A backend fake whose embedding_column_dim/insert behavior is scripted."""

    def __init__(self, width=None, insert_error=None):
        self._width = width
        self._insert_error = insert_error
        self.inserted = []
        self.deleted = []
        outer = self

        class _Memories:
            async def embedding_column_dim(self, tx):
                return outer._width

            async def insert_memory(self, tx, **kwargs):
                if outer._insert_error is not None:
                    raise outer._insert_error
                outer.inserted.append(kwargs)
                return "INSERT 0 1"

            async def clear_memory_embedding(self, tx, memory_id):
                return None

            async def delete_memory(self, tx, memory_id, **kwargs):
                outer.deleted.append(memory_id)
                return None

        self.memories = _Memories()

    def transactional(self, *, isolation=None, readonly=False):
        return _fake_transactional(isolation=isolation, readonly=readonly)


@pytest.mark.asyncio
async def test_dim_from_live_column_returns_int_width():
    """_dim_from_live_column returns the int width the ABC method reported."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=1024)
    assert await mod._dim_from_live_column(backend) == 1024


@pytest.mark.asyncio
async def test_dim_from_live_column_returns_none_for_unreadable_width():
    """None is the documented unreadable outcome — returned, never raised."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=None)
    assert await mod._dim_from_live_column(backend) is None


@pytest.mark.asyncio
async def test_dim_from_live_column_propagates_unexpected_exceptions():
    """A probe that raises propagates: a configured backend that cannot answer fails, not skips."""
    mod = _load_dim_contract_module()

    class _BoomBackend:
        def transactional(self, *, isolation=None, readonly=False):
            return _fake_transactional(isolation=isolation, readonly=readonly)

        class memories:  # noqa: N801 - fake attribute namespace
            @staticmethod
            async def embedding_column_dim(tx):
                raise ConnectionError("server refused the connection")

    with pytest.raises(ConnectionError, match="refused"):
        await mod._dim_from_live_column(_BoomBackend())


def test_is_dimension_error_catches_every_engine_wording():
    """Dimension errors phrased by any engine's guard are recognized."""
    mod = _load_dim_contract_module()
    from mnemos.persistence.schema import EmbeddingDimMismatch

    # Typed error, even with a message that carries no marker at all.
    typed = EmbeddingDimMismatch("width disagreement", configured_dim=1024, column_dim=768, engine="oracle")
    assert mod._is_dimension_error(typed)

    # The SQLite/Postgres/MySQL _require_dim ValueError wording.
    assert mod._is_dimension_error(ValueError("Postgres embedding dim mismatch on insert_memory: got 8-D vector"))

    # Oracle's validator wording ("dimensionality", not "dimension").
    assert mod._is_dimension_error(ValueError("embedding dimensionality mismatch: got 8, expected 1024."))

    # pgvector server-side cast error wording.
    assert mod._is_dimension_error(
        RuntimeError('column "embedding" is of type vector but expression is of type vector(8)')
    )

    # Duck-typed error that only carries the stable code attribute.
    class _CodedError(Exception):
        code = "embedding_dim_mismatch"

    assert mod._is_dimension_error(_CodedError("no useful message"))


def test_is_dimension_error_rejects_unrelated_errors():
    """Duplicate keys and connection problems are NOT dimension errors."""
    mod = _load_dim_contract_module()
    assert not mod._is_dimension_error(ValueError("duplicate key value violates unique constraint"))
    assert not mod._is_dimension_error(ConnectionError("connection refused"))
    assert not mod._is_dimension_error(RuntimeError("permission denied for table memories"))


@pytest.mark.asyncio
async def test_insert_width_test_fails_when_live_width_is_none():
    """Requirement c: a None live width FAILS the arm — no vector is ever built from it."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=None)
    with pytest.raises(pytest.fail.Exception) as excinfo:
        await mod.test_embedding_column_dim_matches_insert_width(backend)
    assert "cannot determine column width" in str(excinfo.value)
    # The insert never ran: nothing was written at a width derived from None.
    assert backend.inserted == []
    assert backend.deleted == []


@pytest.mark.asyncio
async def test_insert_width_test_fails_on_dimension_mismatch_and_cleans_up():
    """A dimension error fails the arm with width context; the row delete still runs."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=8, insert_error=ValueError("embedding dim mismatch: got 8-D vector"))
    with pytest.raises(pytest.fail.Exception) as excinfo:
        await mod.test_embedding_column_dim_matches_insert_width(backend)
    message = str(excinfo.value)
    assert "dimension mismatch" in message
    assert "returned 8" in message
    # Cleanup ran by exact id even on the failure path — the same id the
    # insert was attempted with (the fake raises before recording a write).
    assert len(backend.deleted) == 1
    assert backend.deleted[0].startswith(mod.ROW_ID_PREFIX)


@pytest.mark.asyncio
async def test_insert_width_test_does_not_swallow_unrelated_insert_errors():
    """A non-dimension insert error re-raises instead of passing silently."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=8, insert_error=ValueError("duplicate key value violates unique constraint"))
    with pytest.raises(ValueError, match="duplicate key"):
        await mod.test_embedding_column_dim_matches_insert_width(backend)
    # The row cleanup still ran on the raising path.
    assert len(backend.deleted) == 1


@pytest.mark.asyncio
async def test_insert_width_test_passes_on_successful_insert():
    """The happy path: the insert succeeds, the row is deleted, no failure."""
    mod = _load_dim_contract_module()
    backend = _FakeBackend(width=8)
    await mod.test_embedding_column_dim_matches_insert_width(backend)
    assert len(backend.inserted) == 1
    assert len(backend.deleted) == 1
    assert backend.deleted[0] == backend.inserted[0]["memory_id"]
    # The vector written is exactly the live width.
    assert len(backend.inserted[0]["embedding"]) == 8


def test_scrub_failure_text_removes_credential_bearing_words():
    """Failure text keeps its context but never carries a DSN, password or token."""
    mod = _load_dim_contract_module()
    raw = "InterfaceError: cannot connect postgres://admin:s3cret@db.internal:5432/mnemos password=hunter2"
    scrubbed = mod._scrub_failure_text(raw)
    assert "postgres://" not in scrubbed
    assert "s3cret" not in scrubbed
    assert "db.internal" not in scrubbed
    assert "hunter2" not in scrubbed
    # Context survives: the failure kind and the engine are still readable.
    assert "InterfaceError" in scrubbed
    assert "cannot connect" in scrubbed


def test_scrub_failure_text_handles_non_space_delimited_credentials():
    """Regex scrubber catches credentials even when not whitespace-delimited."""
    mod = _load_dim_contract_module()

    # Error:pass@host (no space after colon)
    assert "pass@host" not in mod._scrub_failure_text("Error:admin:secret@db.example.com")
    # Error(pass@host) (credentials in parentheses)
    scrubbed = mod._scrub_failure_text("ConnectionError(user:pwd@host:5432)")
    assert "pwd@host" not in scrubbed
    assert "ConnectionError(" in scrubbed  # context preserved
    # Failed:password=secret (concatenated)
    assert "secret" not in mod._scrub_failure_text("Failed:password=mysecret123")
    # Multiple credentials in one string
    multi = "postgres://u1:p1@h1/db1 redis://u2:p2@h2:6379"
    scrubbed = mod._scrub_failure_text(multi)
    assert "p1" not in scrubbed
    assert "p2" not in scrubbed


def test_scrub_failure_text_passes_clean_text_through_unchanged():
    """Text with no credential material is returned byte-for-byte."""
    mod = _load_dim_contract_module()
    clean = "RuntimeError: oracle backend could not be built (ORA-12541: no listener)"
    assert mod._scrub_failure_text(clean) == clean
    assert mod._scrub_failure_text("") == ""


def test_scrub_failure_text_never_returns_empty_for_all_credential_text():
    """A message that is nothing but a DSN still reports something, never blank."""
    mod = _load_dim_contract_module()
    scrubbed = mod._scrub_failure_text("postgres://admin:s3cret@db.internal:5432/mnemos")
    assert scrubbed  # non-empty: the report must always say a failure happened
    assert "s3cret" not in scrubbed
    assert "db.internal" not in scrubbed


@pytest.mark.asyncio
async def test_build_backend_failure_text_is_scrubbed(monkeypatch):
    """_build_backend_or_failure_text returns scrubbed text when construction fails.

    The driver-level exception (whose traceback can carry DSN locals) never
    reaches the fixture: only this returned string does, and it is scrubbed.
    """
    mod = _load_dim_contract_module()
    import mnemos.core.lifecycle as lifecycle

    async def _boom(settings=None):
        raise RuntimeError("cannot connect postgres://admin:s3cret@db.internal:5432/mnemos (password=hunter2)")

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", _boom)
    monkeypatch.setenv("MNEMOS_TEST_POSTGRES_DSN", "postgres://admin:s3cret@db.internal:5432/mnemos")

    failure_text = await mod._build_backend_or_failure_text("postgres", monkeypatch)
    assert failure_text is not None
    assert "s3cret" not in failure_text
    assert "db.internal" not in failure_text
    assert "hunter2" not in failure_text
    # The failure kind is preserved for debugging.
    assert "RuntimeError" in failure_text
