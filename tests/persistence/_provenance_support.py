"""Shared plumbing for the provenance contract suites (MNEMOS 8).

Used by the six-engine contracts for the signed audit payload version,
signed recall receipts and lineage verification. It owns three things:

* opening one backend per engine: SQLite on a temporary file always, and
  each live engine when its ``MNEMOS_TEST_*_DSN`` variable is set. Live
  arms are built through ``tests/persistence/_embedding_dim.py`` so the
  backend is configured at the width the shared database was provisioned
  with; nothing here sets the embedding width itself;
* per-run identifiers: every id, owner and namespace a contract writes
  carries a tag drawn fresh for each pytest run, so two runs against the
  same shared database can never collide;
* cleanup: ``purge_memory`` removes every row a contract created for one
  memory id (audit chain entries included) and is safe to call when
  nothing exists, so contracts call it before and after each case and a
  rerun after an interrupted run starts clean.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest

from mnemos.audit.route_helper import memory_id_to_audit_bytes
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.persistence._test_purge import purge_owned_memories

DSN_ENVS = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

#: Engines whose backend is selected through a per-engine shortcut variable.
_SHORTCUT_ENVS = {"oracle": "ORACLE_DSN", "db2": "DB2_DSN"}

ALL_ENGINES = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

ENGINE_PARAMS = [pytest.param(name, id=name) for name in ALL_ENGINES]

#: Fresh for every pytest run.
RUN_TAG = uuid.uuid4().hex[:12]


def run_id(prefix: str, name: str) -> str:
    """A memory id unique to this run: ``<prefix>-<run tag>-<name>``."""
    return f"{prefix}-{RUN_TAG}-{name}"


def signing_material(label: str) -> bytes:
    """Deterministic 32 bytes of signing input for a contract.

    Derived, never a literal: the bytes only ever sign rows the contract
    itself created and deletes again.
    """
    return hashlib.sha256(f"provenance-contract/{label}".encode()).digest()


def root_visibility() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


async def open_engine(name: str, tmp_path: Any) -> AsyncIterator[Any]:
    """Yield an open backend for ``name``; skip when its DSN is not set."""
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend
        from tests.persistence._embedding_dim import provisioned_settings

        backend = SqliteBackend(tmp_path / "provenance-contract.db", provisioned_settings())
        await backend.open()
        try:
            yield backend
        finally:
            await backend.close()
        return
    env = DSN_ENVS[name]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{name} backend not configured — set {env} to a live database to run this arm")
    from tests.persistence._embedding_dim import build_live_backend

    shortcut = _SHORTCUT_ENVS.get(name)
    backend = await build_live_backend(name, dsn, extra_env={shortcut: dsn} if shortcut else None)
    try:
        yield backend
    finally:
        await backend.close()


def memory_kwargs(
    memory_id: str,
    *,
    owner_id: str,
    namespace: str,
    permission_mode: int = 600,
    content: str = "provenance contract content",
    metadata: dict[str, Any] | None = None,
    category: str = "facts",
) -> dict[str, Any]:
    return dict(
        memory_id=memory_id,
        content=content,
        category=category,
        subcategory=None,
        metadata_json=json.dumps(metadata or {}),
        quality_rating=75,
        owner_id=owner_id,
        namespace=namespace,
        permission_mode=permission_mode,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=None,
        updated=None,
    )


def metadata_dict(value: Any) -> dict[str, Any]:
    """A row's metadata as a mapping (the JSON channel may arrive as text)."""
    if value is None:
        return {}
    if isinstance(value, str):
        return json.loads(value) if value else {}
    return dict(value)


async def _sql(backend: Any, sql: str, params: tuple = ()) -> None:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def purge_memory(backend: Any, memory_id: str) -> None:
    """Remove every row a contract created for ``memory_id``; idempotent."""
    await purge_owned_memories(_sql, backend, ids=[memory_id], include_audit_chain=True)


async def purge_audit_root(backend: Any, global_root: bytes) -> None:
    """Remove one sealed-window root a contract created; idempotent."""
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("DELETE FROM memory_audit_roots WHERE global_root = ?", global_root)


async def chain_rows(backend: Any, memory_id: str) -> list[dict[str, Any]]:
    """Every chain row of one memory, newest first, by walking the links."""
    rows: list[dict[str, Any]] = []
    async with backend.transactional() as tx:
        row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
        while row is not None:
            rows.append(dict(row))
            prev = row.get("prev_entry_id")
            if prev is None or len(rows) > 64:
                break
            row = await backend.audit_chain.get_audit_entry_by_id(tx, bytes(prev))
    return rows


def use_signing_material(monkeypatch: pytest.MonkeyPatch, material: bytes) -> None:
    """Make the configured audit writer sign with ``material`` for one test.

    The real settings object stays in place (backends read other settings
    from it while they work); only the signing input is swapped, and
    ``monkeypatch`` restores both at teardown.
    """
    import mnemos.core.config as config

    settings = config.get_settings()
    monkeypatch.setattr(settings.server, "session_secret", material.hex())
    monkeypatch.setattr(config, "get_settings", lambda: settings)
