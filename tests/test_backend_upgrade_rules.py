"""Rules the storage layer keeps on upgrade and on read, checked without a server."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from mnemos.api.dependencies import UserContext
from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.domain.models import redact_metadata_with_stored
from mnemos.persistence.sqlite import _version_exclude_namespaces_clause
from mnemos.persistence.version_snapshot import branch_row_id, report_repeated_version_numbers
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.test_script_db2_apply_migration import _load_script

MIGRATIONS = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_db2"
VAULT_TEXT = "INFRASTRUCTURE CREDENTIALS: WORKER-C root login password is DenylistSelfTest2NotReal99"


def test_branch_keys_differ_when_the_names_contain_the_separator():
    assert branch_row_id("mem_1", "main") == "mem_1:main"
    assert branch_row_id("a:b", "c") != branch_row_id("a", "b:c")
    long = "m" * 90
    assert branch_row_id(f"{long}:b", "c" * 20) != branch_row_id(long, "b:" + "c" * 20)


@pytest.mark.parametrize("scope", [s for s in VisibilityScope if s != VisibilityScope.ROOT_BYPASS])
def test_only_root_reads_the_vault_by_naming_it(scope):
    root = UserContext(user_id="root", role="root", namespace=VAULT_NAMESPACE, group_ids=[], authenticated=True)
    alice = UserContext(user_id="alice", role="user", namespace=VAULT_NAMESPACE, group_ids=[], authenticated=True)
    admitted = VisibilityFilter.for_read(root, namespace=VAULT_NAMESPACE)
    restricted = (
        VisibilityFilter.for_read(alice, namespace=VAULT_NAMESPACE)
        if scope == VisibilityScope.READABLE
        else VisibilityFilter.for_mutation(alice, namespace=VAULT_NAMESPACE)
    )

    assert admitted.scope == VisibilityScope.ROOT_BYPASS
    assert admitted.namespace == restricted.namespace == VAULT_NAMESPACE
    assert _version_exclude_namespaces_clause(admitted) == ("", [])
    assert restricted.scope == scope
    excluded = (
        "(namespace IS NULL OR namespace NOT IN (?)) AND " + unmarked_vault_sql("metadata"),
        [VAULT_NAMESPACE],
    )
    assert _version_exclude_namespaces_clause(restricted) == excluded
    assert _version_exclude_namespaces_clause(
        VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), VAULT_NAMESPACE, exclude_namespaces=(VAULT_NAMESPACE,))
    ) == excluded


def test_vaulted_metadata_without_recorded_paths_is_masked():
    stored = {
        "secret_vaulted": True,
        "note": VAULT_TEXT,
        "nested": {"secret_note": VAULT_TEXT, "count": 3},
        "plain": "a sentence",
    }
    for raw in (stored, json.dumps(stored)):
        shown = redact_metadata_with_stored(raw, raw)
        assert "DenylistSelfTest2NotReal99" not in json.dumps(shown)
    # Rows outside the vault, and paths that were recorded, are read as before.
    plain = {"note": "a sentence"}
    assert redact_metadata_with_stored(plain, plain) == plain


class _Pool:
    def __init__(self, rows):
        self.rows, self.closed = rows, 0

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def cursor(self):
        return self

    async def execute(self, sql):
        assert "HAVING COUNT(*) > 1" in sql

    async def fetchall(self):
        return self.rows

    async def close(self):
        self.closed += 1


async def _call(function, *args):
    return await function(*args)


def test_repeated_version_numbers_are_reported(caplog):
    pool = _Pool([("mem_1", "main", 3, 2)])
    with caplog.at_level(logging.WARNING, logger="mnemos.persistence.version_snapshot"):
        assert asyncio.run(report_repeated_version_numbers(pool, _call)) == 1
        assert "mem_1" in caplog.text and "version_number_reconciliation.md" in caplog.text
        caplog.clear()
        assert asyncio.run(report_repeated_version_numbers(_Pool([]), _call)) == 0
    assert caplog.text == "" and pool.closed == 1
    guide = (Path(__file__).resolve().parents[1] / "docs" / "version_number_reconciliation.md").read_text()
    assert "all stored rows" in guide and "visibility filters" in guide
    query = guide.split("SELECT v.memory_id", 1)[1].split("```", 1)[0]
    assert "HAVING COUNT(*) > 1" in query and "deleted_at" not in query


def test_the_db2_script_splits_like_the_server():
    script = _load_script()
    statements = script._split_statements((MIGRATIONS / "0093_pinakes_schedule_store.sql").read_text())
    assert len(statements) == 6 and all(len(re.findall(r"(?m)^CREATE ", s)) == 1 for s in statements)


@pytest.mark.skipif(not os.environ.get("MNEMOS_TEST_DB2_DSN"), reason="set MNEMOS_TEST_DB2_DSN to run on Db2")
def test_the_db2_script_replays_an_applied_migration(capsys):
    from mnemos.persistence.db2 import create_db2_pool

    script, dsn = _load_script(), os.environ["MNEMOS_TEST_DB2_DSN"]

    async def tables():
        pool = await create_db2_pool(dsn, min_size=1, max_size=1)
        try:
            async with pool.acquire() as conn:
                cursor = conn.cursor()
                await cursor.execute(
                    "SELECT COUNT(*) FROM syscat.tables WHERE tabschema = CURRENT SCHEMA "
                    "AND tabname LIKE 'PINAKES_SCHEDULE%'"
                )
                return int((await cursor.fetchall())[0][0])
        finally:
            await pool.close()

    for name in ("0093_pinakes_schedule_store.sql", "0098_embedding_vector_space.sql"):
        for _ in range(2):
            asyncio.run(script._apply(dsn, MIGRATIONS / name, 1024))
    assert "FAIL" not in capsys.readouterr().out
    assert asyncio.run(tables()) >= 2
