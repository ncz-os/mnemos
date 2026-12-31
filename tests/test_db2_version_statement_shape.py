"""Db2 statement shapes that only a server would otherwise check."""

from __future__ import annotations

import inspect
import re

import pytest

from mnemos.persistence import db2


def _select_list_markers(source: str) -> list[str]:
    """Bare parameter markers in the select list of an ``INSERT ... SELECT``."""
    bare = []
    for statement in re.findall(r"INSERT INTO.*?SELECT(.*?)\bFROM\b", source, re.S):
        untyped = re.sub(r"CAST\(\?\s+AS\s+[A-Z]+(?:\([0-9A-Z]+\))?\)", "", statement)
        bare += re.findall(r"\?", untyped)
    return bare


def test_select_list_markers_are_typed():
    for owner in (db2.Db2VersionRepository, db2.Db2MorpheusRepository):
        assert "INSERT INTO" in inspect.getsource(owner)
        assert _select_list_markers(inspect.getsource(owner)) == []


def test_delete_paths_lock_the_row_they_describe():
    for name in ("soft_delete_memory", "delete_memory"):
        source = inspect.getsource(getattr(db2.Db2MemoryRepository, name))
        assert "for_update=True" in source, name


def test_reconstruction_requires_a_unique_numbered_head():
    from mnemos.persistence import oracle, postgres
    from mnemos.persistence.base import AmbiguousVersionNumber
    from mnemos.persistence.branch_log import checked_branch_heads

    for repo in (db2.Db2BranchRepository, oracle.OracleBranchRepository, postgres.PostgresBranchRepository):
        sql = inspect.getsource(repo.fetch_memory_branch_heads)
        assert "version_num IS NOT NULL" in sql
        assert "COUNT(*) OVER (PARTITION BY memory_id, branch, version_num)" in sql
    candidate = {"memory_id": "m", "branch": "draft", "head_version_id": "v"}
    assert checked_branch_heads([{**candidate, "version_num": 3, "holders": 1}]) == [candidate]
    with pytest.raises(AmbiguousVersionNumber):
        checked_branch_heads([{**candidate, "version_num": 3, "holders": 2}])


@pytest.mark.parametrize("dialect", ["oracle", "db2"])
def test_public_federation_queries_use_native_remainders(monkeypatch, dialect):
    from mnemos.core import config, eligibility
    from mnemos.persistence.federation_journal import _redispatch_eligible_predicate

    monkeypatch.setattr(config, "federation_feed_include_private", lambda: False)
    assert "MOD(m.permission_mode, 10)" in eligibility.eligible_for_federation("m", dialect=dialect)
    assert "MOD(permission_mode, 10)" in _redispatch_eligible_predicate(dialect)


def test_only_date_conversion_accepts_an_alter_permission_refusal():
    from pathlib import Path

    migration = Path(db2.__file__).parents[1] / "db_migrations/migrations_db2/0095_deletion_log_timestamps.sql"
    blocks = migration.read_text().split("END@")
    handler = "DECLARE EXIT HANDLER FOR SQLSTATE '42501'"
    assert [handler in block for block in blocks[:4]] == [True, True, False, False]
    assert "SET DEFAULT CURRENT TIMESTAMP" in blocks[2]
    assert "ADMIN_GET_TAB_INFO" in blocks[3] and "ADMIN_CMD" in blocks[3]
