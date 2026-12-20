"""``_ensure_mysql_columns`` must be a no-op for a table that does not exist yet."""

import asyncio

from mnemos.persistence.mysql import _ensure_mysql_columns


class _Cursor:
    def __init__(self, columns, executed):
        self._columns, self._executed = columns, executed

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=None):
        self._executed.append(sql)

    async def fetchall(self):
        return [(c,) for c in self._columns]


class _Conn:
    def __init__(self, columns):
        self.columns, self.executed = columns, []

    def cursor(self):
        return _Cursor(self.columns, self.executed)


def test_missing_table_issues_no_alter():
    conn = _Conn([])
    asyncio.run(_ensure_mysql_columns(conn, "pinakes_review", {"source_metadata": "source_metadata JSON NULL"}))
    assert not any(sql.lstrip().upper().startswith("ALTER") for sql in conn.executed)


def test_existing_table_missing_column_is_added():
    conn = _Conn(["namespace"])
    asyncio.run(_ensure_mysql_columns(conn, "pinakes_review", {"source_metadata": "source_metadata JSON NULL"}))
    assert any("ADD COLUMN source_metadata" in sql for sql in conn.executed)


def test_existing_table_with_column_is_untouched():
    conn = _Conn(["namespace", "source_metadata"])
    asyncio.run(_ensure_mysql_columns(conn, "pinakes_review", {"source_metadata": "source_metadata JSON NULL"}))
    assert not any("ALTER" in sql.upper() for sql in conn.executed)
