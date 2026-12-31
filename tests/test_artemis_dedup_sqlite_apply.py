"""ARTEMIS dedup apply paths against a real SQLite backend.

The fake-pool CLI tests pin the command wiring; these pin the same commands
end to end on the smallest real backend, so the apply path is exercised
through the repository ABC (``find_duplicate_content_groups`` ->
``mutate_exact_duplicates``) instead of a stub. That matters because
``mutate_exact_duplicates`` is a *concrete* ``MemoryRepository`` method: a
duck-typed repository that only inherits the ABC picks up the shared SQL
implementation and runs it against a fake pool, which returns nothing.
"""

from __future__ import annotations

import asyncio
import json

import pytest
from typer.testing import CliRunner

from mnemos.core import config as core_config
from mnemos.persistence.sqlite import SqliteBackend

_DEDUP_ENV = (
    "MNEMOS_ARTEMIS_DEDUP_MODE",
    "MNEMOS_ARTEMIS_DEDUP_CROSS_NAMESPACE",
)


class _Settings:
    class database:
        embedding_dim = 8


@pytest.fixture(autouse=True)
def _reset_artemis_dedup_settings(monkeypatch):
    for key in _DEDUP_ENV:
        monkeypatch.delenv(key, raising=False)
    core_config.reload_settings()
    yield
    for key in _DEDUP_ENV:
        monkeypatch.delenv(key, raising=False)
    core_config.reload_settings()


async def _insert(backend, *, memory_id, content, created):
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=5,
            owner_id="alice",
            namespace="lab",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=created,
            updated=created,
        )


async def _seed(tmp_path):
    backend = SqliteBackend(tmp_path / "dedup.db", _Settings())
    await backend.open()
    await _insert(backend, memory_id="mem_keep", content="same", created="2026-01-02T00:00:00")
    await _insert(backend, memory_id="mem_dup", content="same", created="2026-01-01T00:00:00")
    return backend


async def _deleted_at(backend, memory_id):
    async with backend.transactional() as tx:
        rows = await tx.conn.execute_fetchall(
            "SELECT deleted_at, consolidated_into FROM memories WHERE id = ?",
            (memory_id,),
        )
    row = rows[0]
    return (row["deleted_at"], row["consolidated_into"])


def _run_dedup(tmp_path, monkeypatch, argv):
    """Seed a SQLite backend, run the CLI command in its OWN event loop, read back.

    The command owns its event loop (``asyncio.run``), so it is invoked with
    no loop running. The backend object survives that loop and is then read
    from a second loop for the assertions.
    """
    from mnemos.cli import main as cli_main

    outcome = {}

    backend = asyncio.run(_seed(tmp_path))

    async def _open_backend(*, provision):
        assert not provision
        return backend, False

    monkeypatch.setattr(cli_main, "_open_cli_persistence_backend", _open_backend)
    outcome["result"] = CliRunner().invoke(cli_main.app, argv)

    async def _read_back():
        try:
            outcome["keeper"] = await _deleted_at(backend, "mem_keep")
            outcome["duplicate"] = await _deleted_at(backend, "mem_dup")
            async with backend.transactional() as tx:
                rows = await tx.conn.execute_fetchall("SELECT content FROM memories WHERE id = ?", ("mem_dup",))
            outcome["duplicate_content"] = rows[0]["content"]
        finally:
            await backend.close()

    asyncio.run(_read_back())
    return outcome


def test_memory_dedup_sqlite_apply_soft_deletes_duplicate(tmp_path, monkeypatch):
    outcome = _run_dedup(tmp_path, monkeypatch, ["artemis", "memory-dedup", "--apply", "--json"])

    result = outcome["result"]
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["deleted_count"] == 1
    assert payload["duplicate_count"] == 1
    assert outcome["keeper"][0] is None
    assert outcome["duplicate"][0] is not None
    # Reversible: the row body is untouched by the soft delete.
    assert outcome["duplicate_content"] == "same"


def test_dedup_sweep_sqlite_auto_merge_consolidates(tmp_path, monkeypatch):
    outcome = _run_dedup(tmp_path, monkeypatch, ["artemis", "dedup-sweep", "--auto-merge", "--json"])

    result = outcome["result"]
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["merged_count"] == 1
    # The sweep consolidates the OLDEST row into the newest keeper.
    assert outcome["keeper"][0] is None
    assert outcome["duplicate"][0] is not None
    assert outcome["duplicate"][1] == "mem_keep"
