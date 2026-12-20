"""Deletion sweeps bind only the placeholders each statement declares."""

from __future__ import annotations

import re

import pytest

from mnemos.persistence import deletion_ops
from mnemos.persistence.deletion_ops import bind_args


class _StrictConn:
    """Rejects a call whose argument count differs from the SQL's placeholders."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def execute(self, sql: str, *args):
        declared = max((int(n) for n in re.findall(r"\$(\d+)", sql)), default=0)
        if declared != len(args):
            raise RuntimeError(f"server expects {declared} arguments, {len(args)} were passed")
        self.calls.append(sql)
        return "DELETE 0"


def test_bind_args_trims_to_the_highest_placeholder():
    assert bind_args("DELETE FROM t WHERE user_id = $1", "u", "ns") == ("u",)
    assert bind_args("DELETE FROM t WHERE a = $1 AND b = $2", "u", "ns", "x") == ("u", "ns")
    assert bind_args("SELECT 1", "u", "ns") == ()


def test_hard_delete_statements_reference_at_most_the_two_sweep_values():
    for _label, _table, sql in deletion_ops._HARD_DELETE_SQL:
        assert max((int(n) for n in re.findall(r"\$(\d+)", sql)), default=0) <= 2


@pytest.mark.asyncio
async def test_every_hard_delete_statement_runs_against_a_strict_connection():
    conn = _StrictConn()
    for _label, _table, sql in deletion_ops._HARD_DELETE_SQL:
        await conn.execute(sql, *bind_args(sql, "user", "ns"))
    assert len(conn.calls) == len(deletion_ops._HARD_DELETE_SQL)
    # The identity statements reference only $1; passing the full list would be rejected.
    one_placeholder = [s for _l, _t, s in deletion_ops._HARD_DELETE_SQL if "$2" not in s]
    assert one_placeholder
    with pytest.raises(RuntimeError):
        await conn.execute(one_placeholder[0], "user", "ns")
